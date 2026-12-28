//! Per-shard cuckoo hash index with lock-free readers.
//!
//! Each bucket is one cache line of eight slots; a slot packs a 16-bit hash
//! tag with the 48-bit address of an [`Entry`] allocation. A key has two
//! candidate buckets, both derived from its hash alone, so a lookup is
//! `bucket -> entry`: two dependent memory accesses, and both candidate
//! buckets can be prefetched before either is needed. Tags reject absent
//! keys without touching any entry, which makes the table its own filter.
//!
//! The index also remembers what was evicted, in the slots it is not using.
//! An evicted entry's slot keeps its tag as a *ghost* (the low bit of the
//! word set, where an entry address has a zero) with a two-bit note from
//! the caller and a sequence number. The table is between 7/16 and 7/8
//! full, so there is room for one to nine ghosts per seven live entries at
//! no memory cost, and an insert that needs a slot takes an empty one or
//! else the oldest ghost in the bucket. An insert of a key that finds its
//! ghost is told so: that key came back soon after being evicted. Tags are
//! never zero, so one masked compare tells a live entry with the right tag
//! from an empty slot, a ghost and every other entry.
//!
//! Readers pin an epoch once per batch and borrow entries under it. There is
//! exactly one writer per shard at a time (the shard mutex), enforced by the
//! [`Writer`] token; writers publish slot words with release stores and
//! retire replaced entries and tables through the epoch collector. Cuckoo
//! displacement copies an item to its new slot before clearing the old one,
//! and a seqlock around each displacement lets a reader that missed retry,
//! so a present key is never invisible to a concurrent reader.
//!
//! The 64-bit key hash is split into disjoint fields: the low bits pick the
//! home bucket, bits 32..48 are the tag, and the cache takes its shard
//! index from the top bits, so no field is constant within a shard. The
//! cache hands over a hash whose every bit depends on the whole key, so each
//! field is even on its own, whatever the keys look like.
//!
//! Collisions never grow the table. It doubles only when it is full (7/8
//! of its slots); a key whose two buckets are full while the table is under
//! half that load displaces an occupant of its home bucket instead. Keys
//! crafted to share buckets therefore cost at most the two buckets they
//! land in, and the table stays bounded by the number of live entries.
//!
//! It shrinks when few entries are left of many ([`Index::shrink`]): a cache
//! full of small values that goes on with large ones would otherwise keep, for
//! good, the memory of an index for all of the small ones.

use std::hint::select_unpredictable;
use std::marker::PhantomData;
use std::mem::ManuallyDrop;
use std::num::NonZeroU64;
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, AtomicPtr, AtomicU64, AtomicUsize, Ordering::*, fence};

use crate::epoch::{Guard, Retire};

use super::shard::{Both, Entry};

const SLOTS: usize = 8;
const MIN_BUCKETS: usize = 64;
/// Grow when the table is this full (in eighths).
const MAX_LOAD_EIGHTHS: usize = 7;
/// Shrink when the table has room for this many times its entries, to one
/// with room for twice as many or a little more: it takes that many inserts to
/// grow again, or half of them to leave to shrink again.
const SPARSE: usize = 16;
/// But not to less than one part in this many: an emptied table goes in more
/// than one resize. A tiny table that fills again at once would have to grow
/// before the one it replaced is moved, and one insert would do all that is
/// left, which is what [`MIGRATE_STEP`] spares it in growing.
const SHRINK_MAX: usize = 8;
const MAX_KICKS: usize = 256;
const PTR_BITS: u32 = 48;
const PTR_MASK: u64 = (1 << PTR_BITS) - 1;
/// Low bit of a slot word, set in a ghost. Entry addresses are at least
/// 8-aligned, so a live word never has it. A ghost's other 47 low bits are
/// the caller's note and a sequence number.
const GHOST: u64 = 1;
/// What the caller wants to remember about an evicted entry: two bits.
/// Ghosts are counted by the low one.
const NOTE_SHIFT: u32 = 1;
const NOTE_MASK: u64 = 0b11;
const SEQ_SHIFT: u32 = 3;
/// Ghost sequence numbers wrap at 45 bits; ages are compared modulo that.
const SEQ_MASK: u64 = (1 << (PTR_BITS - SEQ_SHIFT)) - 1;
/// The bits that tell a live entry of one tag from everything else: the tag
/// and the ghost bit.
const MATCH: u64 = !PTR_MASK | GHOST;
/// Retries of the displacement walk (with a fresh seed) before growing.
const MAX_WALKS: usize = 4;
/// Buckets ahead of the one being moved whose entries' headers a resize
/// prefetches.
const GROW_AHEAD: usize = 8;
/// Lines of an entry prefetched from its slot word alone, its length not
/// known yet: its header, its key and the start of its value.
pub(super) const WARM_LINES: usize = 3;
/// Buckets of the outgrown table a write moves to the new one while a
/// resize is under way (see [`Index::migrate`]). A doubled table takes
/// seven inserts per outgrown bucket to fill, so even one per write would
/// finish in time; two keeps the reader's second table short-lived.
const MIGRATE_STEP: usize = 2;

/// A `(bucket, slot)` position in a table.
type Slot = (usize, usize);

const _: () = assert!(
    std::mem::size_of::<usize>() == 8,
    "oxicache-server supports 64-bit targets only (48-bit pointer packing)"
);

#[repr(C, align(64))]
struct Bucket([AtomicU64; SLOTS]);

impl Bucket {
    /// The slots whose word has the tag `tag`, live or a ghost (0: the empty
    /// slots, as no key's tag is 0), as bit `2 * i` for slot `i`. The words
    /// are read relaxed, so a match is a candidate: the caller reloads the
    /// slot, which also tells a ghost from an entry (see [`MATCH`]).
    ///
    /// On x86_64 the eight tags are gathered into one SSE2 register and
    /// compared at once, as DPDK's `rte_hash` compares the signatures it
    /// keeps side by side: half the instructions of comparing whole words,
    /// and a miss, which reads two buckets, fits more lookups in the CPU's
    /// window.
    #[cfg(all(target_arch = "x86_64", not(miri)))]
    #[inline(always)]
    fn matches(&self, tag: u16) -> u32 {
        use std::arch::x86_64::*;
        // SAFETY: SSE2 is part of the x86_64 baseline.
        unsafe {
            let eq = _mm_cmpeq_epi16(self.tags(), _mm_set1_epi16(tag as i16));
            _mm_movemask_epi8(eq) as u32 & 0x5555
        }
    }

    /// [`matches`](Self::matches) of two buckets in one mask with a bit per
    /// slot: bit `i` for slot `i` of `a`, bit `SLOTS + i` for that of `b`.
    #[cfg(all(target_arch = "x86_64", not(miri)))]
    #[inline(always)]
    fn matches_either(a: &Self, b: &Self, tag: u16) -> u32 {
        use std::arch::x86_64::*;
        // SAFETY: SSE2 is part of the x86_64 baseline.
        unsafe {
            let tag = _mm_set1_epi16(tag as i16);
            let (a, b) = (
                _mm_cmpeq_epi16(a.tags(), tag),
                _mm_cmpeq_epi16(b.tags(), tag),
            );
            _mm_movemask_epi8(_mm_packs_epi16(a, b)) as u32
        }
    }

    #[cfg(any(not(target_arch = "x86_64"), miri))]
    #[inline(always)]
    fn matches_either(a: &Self, b: &Self, tag: u16) -> u32 {
        let has = |b: &Self, i| (tag_of_word(b.slot(i).load(Relaxed)) == tag) as u32;
        (0..SLOTS).fold(0, |m, i| m | has(a, i) << i | has(b, i) << (SLOTS + i))
    }

    /// The tags of the eight slots, that of slot `i` in lane `i`.
    #[cfg(all(target_arch = "x86_64", not(miri)))]
    #[inline(always)]
    fn tags(&self) -> std::arch::x86_64::__m128i {
        use std::arch::x86_64::*;
        // SAFETY: SSE2 is part of the x86_64 baseline.
        unsafe {
            // The high halves of four words, each shifted down to its tag.
            // The shift keeps the sign, so that the pack, which saturates
            // signed, keeps every tag as it is.
            let four = |a, b| {
                let high =
                    _mm_shuffle_ps::<0b11_01_11_01>(_mm_castsi128_ps(a), _mm_castsi128_ps(b));
                _mm_srai_epi32::<16>(_mm_castps_si128(high))
            };
            _mm_packs_epi32(
                four(self.pair::<0>(), self.pair::<1>()),
                four(self.pair::<2>(), self.pair::<3>()),
            )
        }
    }

    /// Slots `2 * I` and `2 * I + 1`, read relaxed by one instruction.
    ///
    /// Rust has no vector atomics, and two `AtomicU64` loads are put back
    /// together by a shuffle, which made the loads most of what
    /// [`matches`](Self::matches) cost. What an `asm!` block does is what the
    /// machine does: `movdqa` reads each aligned 8-byte half in one piece,
    /// so this is two relaxed loads. The one case it is slower in is a slot
    /// stored a few instructions earlier, whose store cannot be forwarded to
    /// a wider load.
    #[cfg(all(target_arch = "x86_64", not(miri)))]
    #[inline(always)]
    fn pair<const I: usize>(&self) -> std::arch::x86_64::__m128i {
        const { assert!(I < SLOTS / 2) };
        let v;
        // SAFETY: `I < SLOTS / 2` (asserted), so the 16 bytes are inside the
        // bucket, which is 64-byte aligned, and they are only read.
        unsafe {
            std::arch::asm!(
                "movdqa {v}, xmmword ptr [{b} + {o}]",
                v = lateout(xmm_reg) v,
                b = in(reg) self,
                o = const I * 16,
                options(readonly, nostack, preserves_flags),
            );
        }
        v
    }

    #[cfg(any(not(target_arch = "x86_64"), miri))]
    #[inline(always)]
    fn matches(&self, tag: u16) -> u32 {
        let mut m = 0;
        for i in 0..SLOTS {
            m |= ((tag_of_word(self.slot(i).load(Relaxed)) == tag) as u32) << (2 * i);
        }
        m
    }

    /// Slot `i` without a bounds check. Every slot index in this module is
    /// either taken `% SLOTS`, a `0..SLOTS` loop index, or half a bit index
    /// of a [`matches`](Self::matches) mask.
    #[inline(always)]
    fn slot(&self, i: usize) -> &AtomicU64 {
        debug_assert!(i < SLOTS);
        // SAFETY: see above; `i < SLOTS` by construction at every call site.
        unsafe { self.0.get_unchecked(i) }
    }
}

/// A table's bucket array, mapped straight from the kernel (zero pages are
/// empty slots) and unmapped on drop. Not `Box<[Bucket]>`: glibc serves
/// those from a thread arena, and every doubling of the index then leaves
/// the previous array behind as a hole the arena keeps resident — measured
/// at ~12 B per cached entry on top of the index itself.
struct Buckets {
    ptr: std::ptr::NonNull<Bucket>,
    len: usize,
}

// SAFETY: the buckets are atomics; the mapping is owned by this value.
unsafe impl Send for Buckets {}
// SAFETY: as for `Send`: shared access goes through the atomics.
unsafe impl Sync for Buckets {}

impl Buckets {
    fn new(len: usize) -> Self {
        // Zero pages are empty buckets, and pages satisfy `Bucket`'s 64-byte
        // alignment. Huge pages once the table is large enough: lookups
        // land on random buckets, and on small pages each one past the
        // first few MiB is a dTLB miss and a page walk.
        let bytes = len * std::mem::size_of::<Bucket>();
        let ptr = super::slab::map_huge(bytes).cast();
        super::slab::grew_outside(bytes);
        Self { ptr, len }
    }
}

impl std::ops::Deref for Buckets {
    type Target = [Bucket];
    #[inline(always)]
    fn deref(&self) -> &[Bucket] {
        // SAFETY: `len` buckets are mapped for the life of `self`.
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.len) }
    }
}

impl Drop for Buckets {
    fn drop(&mut self) {
        // SAFETY: mapped by `new` with this size; the table is being dropped.
        unsafe { super::slab::unmap(self.ptr.cast(), self.len * std::mem::size_of::<Bucket>()) }
    }
}

/// Line-aligned so the header every lookup reads (`buckets`, `mask`) never
/// shares a line with a neighbouring allocation another thread writes.
#[repr(align(64))]
struct Table {
    buckets: Buckets,
    mask: usize,
    /// Whether dropping this table drops the entry handles in its slots.
    /// Cleared for tables retired by a resize, whose handles moved on;
    /// atomic because readers may still borrow the table at that point.
    owns: AtomicBool,
}

impl Table {
    fn new(buckets: usize) -> Self {
        let buckets = buckets.next_power_of_two().max(MIN_BUCKETS);
        assert!(
            buckets <= 1 << 32,
            "bucket index would overlap the tag bits"
        );
        Self {
            buckets: Buckets::new(buckets),
            mask: buckets - 1,
            owns: AtomicBool::new(true),
        }
    }

    #[inline]
    fn home(&self, hash: u64) -> usize {
        hash as usize & self.mask
    }

    /// Bucket `b` without a bounds check. Bucket indices only ever come from
    /// [`home`](Self::home) and [`alt`](Self::alt), which mask with
    /// `mask = buckets.len() - 1` (the length is a power of two).
    #[inline(always)]
    fn bucket(&self, b: usize) -> &Bucket {
        debug_assert!(b <= self.mask && self.mask + 1 == self.buckets.len());
        // SAFETY: `b <= mask < buckets.len()` at every call site.
        unsafe { self.buckets.get_unchecked(b) }
    }

    /// Partial-key cuckoo: the alternate bucket depends only on the home
    /// bucket and the tag, so it can be recomputed from a slot word.
    #[inline]
    fn alt(&self, bucket: usize, tag: u16) -> usize {
        let h = (tag as usize).wrapping_mul(0x9E37_79B9) | 1;
        (bucket ^ h) & self.mask
    }

    /// The two buckets a key of `hash` may be in.
    #[inline(always)]
    fn pair(&self, hash: u64) -> [usize; 2] {
        let b1 = self.home(hash);
        [b1, self.alt(b1, tag_of(hash))]
    }

    /// Prefetch both candidate buckets of `hash`.
    #[inline(always)]
    fn prefetch(&self, hash: u64) {
        let [b1, b2] = self.pair(hash);
        prefetch_line(self.bucket(b1));
        prefetch_line(self.bucket(b2));
    }

    /// Whether either candidate bucket of `hash` holds its tag, an entry's
    /// or a ghost's.
    #[inline]
    fn holds_tag(&self, hash: u64) -> bool {
        let tag = tag_of(hash);
        let [b1, b2] = self.pair(hash);
        self.bucket(b1).matches(tag) | self.bucket(b2).matches(tag) != 0
    }

    /// Prefetch the header and first value lines of every entry whose tag
    /// matches `hash`. Addresses come from the slot words alone, so value
    /// lines need not wait for the header's `len`, and a batch's misses are
    /// all in flight at once. Returns the first match's slot: most likely
    /// that of the key with this hash, which has not been compared.
    ///
    /// The two buckets are compared as one: which of them holds the key is
    /// not to be guessed, and a mispredicted branch here would delay the
    /// prefetches of the keys after it.
    #[inline(always)]
    fn prefetch_entries(&self, hash: u64) -> Option<&AtomicU64> {
        let tag = tag_of(hash);
        let [b1, b2] = self.pair(hash);
        let mut m = Bucket::matches_either(self.bucket(b1), self.bucket(b2), tag);
        let mut first = None;
        while m != 0 {
            let i = m.trailing_zeros() as usize;
            m &= m - 1;
            let b = select_unpredictable(i < SLOTS, b1, b2);
            let s = self.bucket(b).slot(i % SLOTS);
            let w = s.load(Relaxed);
            if w & MATCH != tag_bits(tag) {
                continue;
            }
            first = first.or(Some(s));
            let p = (w & PTR_MASK) as *const u8;
            for i in 0..WARM_LINES {
                // Hints past a short entry's end are harmless.
                prefetch_addr(p.wrapping_add(i * 64));
            }
        }
        first
    }

    /// Prefetch the headers of the live entries in the bucket `GROW_AHEAD`
    /// past `b`, if there is one, for a resize that places bucket `b` now.
    /// Each entry is placed by its hash, which is in its header: a miss per
    /// entry, in an order no prefetcher can guess, which this overlaps.
    #[inline]
    fn prefetch_ahead(&self, b: usize) {
        if let Some(next) = self.buckets.get(b + GROW_AHEAD) {
            for s in &next.0 {
                let w = s.load(Relaxed);
                if is_live(w) {
                    prefetch_addr((w & PTR_MASK) as *const u8);
                }
            }
        }
    }

    /// Inlined into lookups: as a call, a single-thread miss takes 113 ns
    /// instead of 99.
    #[inline]
    fn find(&self, hash: u64, key: &[u8]) -> Option<(usize, usize, u64)> {
        let tag = tag_of(hash);
        let [b1, b2] = self.pair(hash);
        self.find_in(b1, tag, key)
            .or_else(|| self.find_in(b2, tag, key))
    }

    /// [`find`](Self::find) in bucket `b`, for a key with the tag `tag`.
    /// Inlined twice: as a loop over the two buckets, which the compiler
    /// no longer unrolls with the keys compared inline, a GET past the
    /// caches keeps its bucket on the stack and takes 2 % longer.
    #[inline(always)]
    fn find_in(&self, b: usize, tag: u16, key: &[u8]) -> Option<(usize, usize, u64)> {
        let bucket = self.bucket(b);
        let mut m = bucket.matches(tag);
        while m != 0 {
            let i = m.trailing_zeros() as usize / 2;
            m &= m - 1;
            // The candidate may be a ghost, or have changed since; only
            // this load's word is dereferenced.
            let w = bucket.slot(i).load(Acquire);
            if w & MATCH != tag_bits(tag) {
                continue;
            }
            // SAFETY: a word that matched is a live entry under the guard.
            let e = unsafe { entry_at(w) };
            if e.has_key(key) {
                return Some((b, i, w));
            }
        }
        None
    }
}

/// What [`Table::search`] found of a key.
enum Search<'t> {
    /// Its entry's slot, and the word there.
    Entry(&'t AtomicU64, u64),
    /// No entry, but a ghost with its tag, in this slot.
    Ghost(&'t AtomicU64),
    Nothing,
}

impl Table {
    /// [`find`](Self::find) for the shard's writer, about to insert: one
    /// look at the two buckets tells the entry to replace, or else the first
    /// ghost with the key's tag, which only it can change meanwhile.
    ///
    /// The buckets are compared one after the other: they may be on their
    /// way still, and while a mask of both ([`Bucket::matches_either`])
    /// waits for both, a predicted branch goes on with the home bucket's
    /// entry. Overwrites past the caches took 6 % longer with one mask.
    #[inline(always)]
    fn search(&self, hash: u64, key: &[u8]) -> Search<'_> {
        let tag = tag_of(hash);
        let mut ghost = Search::Nothing;
        for b in self.pair(hash) {
            let bucket = self.bucket(b);
            let mut m = bucket.matches(tag);
            while m != 0 {
                let i = m.trailing_zeros() as usize / 2;
                m &= m - 1;
                let s = bucket.slot(i);
                let w = s.load(Acquire);
                if w & GHOST != 0 {
                    if matches!(ghost, Search::Nothing) {
                        ghost = Search::Ghost(s);
                    }
                    continue;
                }
                // SAFETY: a tagged word that is no ghost is a live entry,
                // and only the caller changes slots.
                let e = unsafe { entry_at(w) };
                if e.has_key(key) {
                    return Search::Entry(s, w);
                }
            }
        }
        ghost
    }

    /// An entry whose hash is `hash`, whatever its key: for the shard's writer.
    fn find_hash(&self, hash: u64) -> Option<(&AtomicU64, u64)> {
        let tag = tag_of(hash);
        for b in self.pair(hash) {
            let bucket = self.bucket(b);
            let mut m = bucket.matches(tag);
            while m != 0 {
                let i = m.trailing_zeros() as usize / 2;
                m &= m - 1;
                let s = bucket.slot(i);
                let w = s.load(Acquire);
                // SAFETY: a tagged word that is no ghost is a live entry, and
                // only the caller changes slots.
                if w & GHOST == 0 && unsafe { entry_at(w) }.hash() == hash {
                    return Some((s, w));
                }
            }
        }
        None
    }

    /// Where the word `want` is, that of an entry of `hash`: for the shard's
    /// writer. Reads no entry.
    #[inline(always)]
    fn find_word(&self, hash: u64, want: u64) -> Option<&AtomicU64> {
        let [b1, b2] = self.pair(hash);
        // As one, as in `prefetch_entries`: either is as likely to have it.
        let mut m = Bucket::matches_either(self.bucket(b1), self.bucket(b2), tag_of_word(want));
        while m != 0 {
            let i = m.trailing_zeros() as usize;
            m &= m - 1;
            let b = select_unpredictable(i < SLOTS, b1, b2);
            let s = self.bucket(b).slot(i % SLOTS);
            if s.load(Relaxed) == want {
                return Some(s);
            }
        }
        None
    }
}

impl Drop for Table {
    fn drop(&mut self) {
        if !*self.owns.get_mut() {
            return;
        }
        for b in self.buckets.iter() {
            for s in &b.0 {
                let w = s.load(Relaxed);
                if is_live(w) {
                    // SAFETY: an owning table holds one handle per live slot.
                    unsafe { drop(entry_from_word(w)) };
                }
            }
        }
    }
}

/// The next value of the placement walks' random sequence (a PCG step).
#[inline]
fn next_seed(seed: usize) -> usize {
    seed.wrapping_mul(6_364_136_223_846_793_005)
        .wrapping_add(1_442_695_040_888_963_407)
}

/// Bits 32..48 of the hash: disjoint from the bucket index (low bits) and
/// from the shard index the cache takes from the top bits. Never zero (0
/// maps to 1), so an empty slot carries no key's tag.
#[inline]
fn tag_of(hash: u64) -> u16 {
    let tag = (hash >> 32) as u16;
    tag | (tag == 0) as u16
}

/// `tag` where a slot word keeps it: what a word holding an entry with that
/// tag equals under [`MATCH`].
#[inline(always)]
fn tag_bits(tag: u16) -> u64 {
    (tag as u64) << PTR_BITS
}

/// Whether a slot word holds an entry (not empty, not a ghost).
#[inline(always)]
fn is_live(w: u64) -> bool {
    w != 0 && w & GHOST == 0
}

#[inline]
fn ghost_word(tag: u16, seq: u64, note: u8) -> u64 {
    debug_assert!(note as u64 <= NOTE_MASK);
    tag_bits(tag) | ((seq & SEQ_MASK) << SEQ_SHIFT) | ((note as u64) << NOTE_SHIFT) | GHOST
}

#[inline]
fn note_of(ghost: u64) -> u8 {
    ((ghost >> NOTE_SHIFT) & NOTE_MASK) as u8
}

/// Evictions since `ghost` was left, the one that left it included, when
/// the sequence stands at `now`. The tag above the ghost's sequence number
/// falls to the mask.
#[inline]
fn age_of(ghost: u64, now: u64) -> u64 {
    now.wrapping_sub(ghost >> SEQ_SHIFT) & SEQ_MASK
}

#[inline]
fn tag_of_word(w: u64) -> u16 {
    (w >> PTR_BITS) as u16
}

#[inline]
fn word(tag: u16, ptr: *const std::ffi::c_void) -> u64 {
    let p = ptr as u64;
    assert_eq!(p & !PTR_MASK, 0, "entry pointer must fit in 48 bits");
    debug_assert_eq!(p & GHOST, 0, "entry pointers are aligned");
    tag_bits(tag) | p
}

/// # Safety
/// `w` must be a slot word whose entry is alive.
#[inline]
unsafe fn entry_at(w: u64) -> ManuallyDrop<Entry> {
    // SAFETY: a live entry's word holds its `into_raw` pointer; the
    // `ManuallyDrop` view takes no reference count.
    ManuallyDrop::new(unsafe { entry_from_word(w) })
}

/// # Safety
/// Takes ownership of the handle stored in `w`.
#[inline]
unsafe fn entry_from_word(w: u64) -> Entry {
    // SAFETY: the caller's contract: the word's handle is ours.
    unsafe { Entry::from_raw((w & PTR_MASK) as *const std::ffi::c_void) }
}

/// What the index remembered of an evicted entry: its age above the two
/// bits of its note, in a word that is never zero since the age is at
/// least 1. So `Option<Ghost>` is one word and [`Inserted`] two, which
/// [`Index::insert`] returns in registers rather than through memory.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Ghost(NonZeroU64);

impl Ghost {
    /// An age of 0 (only after the sequence wraps onto the ghost's own
    /// number) reads as 1.
    #[inline]
    fn new(note: u8, age: u64) -> Self {
        debug_assert!(note as u64 <= NOTE_MASK);
        let word = age.clamp(1, SEQ_MASK) << 2 | (note as u64 & NOTE_MASK);
        Self(NonZeroU64::new(word).expect("the age is at least 1"))
    }

    /// The two bits the eviction recorded.
    #[inline]
    pub fn note(self) -> u8 {
        (self.0.get() & NOTE_MASK) as u8
    }

    /// Evictions since that one, itself included: at least 1.
    #[inline]
    pub fn age(self) -> u64 {
        self.0.get() >> 2
    }
}

impl std::fmt::Debug for Ghost {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Ghost")
            .field("note", &self.note())
            .field("age", &self.age())
            .finish()
    }
}

/// What [`Index::insert`] did.
pub enum Inserted {
    /// The key was not present. With the ghost of an evicted entry of this
    /// key's tag, if the index still held one in the key's buckets; the
    /// ghost is consumed.
    New(Option<Ghost>),
    /// The key was present; this is its previous handle.
    Replaced(Entry),
    /// The key was not present, and both its buckets were full of colliding
    /// keys while the table was mostly empty: this unrelated entry was
    /// pushed out of its slot to make room. The caller evicts it.
    Displaced(Entry),
}

#[cfg(test)]
impl Inserted {
    fn is_new(&self) -> bool {
        matches!(self, Self::New(_))
    }

    fn replaced(self) -> Option<Entry> {
        match self {
            Self::Replaced(e) => Some(e),
            _ => None,
        }
    }
}

/// Single-writer token: constructed once per shard and kept inside the
/// shard's mutex, so holding `&mut Writer` proves the mutex is held.
pub struct Writer {
    /// Entries a [`rebuild`](Index::rebuild) found no place for: out of the
    /// index, and for the caller to evict.
    stranded: Vec<Entry>,
}

impl Writer {
    pub(super) fn new() -> Self {
        Self {
            stranded: Vec::new(),
        }
    }

    /// The next entry a resize pushed out of the index. To be asked for
    /// after every insert, remove and [`Index::migrate_some`].
    #[inline]
    pub fn stranded(&mut self) -> Option<Entry> {
        self.stranded.pop()
    }
}

/// What every lookup reads, on a line of its own: a writer's bookkeeping
/// stores must not invalidate the line readers need to find the table.
#[repr(align(128))]
struct ReadHot {
    table: AtomicPtr<Table>,
    /// The table `table` replaced, while its entries are being moved over
    /// (null otherwise): every entry is in exactly one of the two.
    old: AtomicPtr<Table>,
    /// Seqlock over every move of an entry between slots: cuckoo
    /// displacement in the live table, a step of a resize, and the swap
    /// that starts or ends one; odd while one is being applied. A reader
    /// that misses re-checks it and retries, so an entry in flight is never
    /// reported absent.
    moving: AtomicU64,
    /// Whether any entry written here ever had a deadline. Not the index's
    /// to know, but every write asks before it takes the shard's mutex, and
    /// the lines after that are other writers' by then.
    has_ttl: AtomicBool,
}

/// A slot that held an entry with a key's tag when the entry was
/// prefetched: where that key's lookup most likely ends. The table it is in
/// stays allocated as long as the guard lives, retired or not.
#[derive(Clone, Copy)]
pub struct Candidate<'g>(&'g AtomicU64);

impl<'g> Candidate<'g> {
    /// The entry in the slot now, if it has one.
    #[inline(always)]
    pub fn entry(self) -> Option<EntryRef<'g>> {
        let w = self.0.load(Acquire);
        is_live(w).then(|| EntryRef {
            // SAFETY: a live entry's word, loaded under the guard.
            inner: unsafe { entry_at(w) },
            _guard: PhantomData,
        })
    }

    /// The entry of `key`, if it is in the slot now: what
    /// [`Index::get`] would find, without the search. A word in a slot is
    /// an entry the index holds at that moment, in a table retired since
    /// too: a resize empties every slot it moves an entry from, before
    /// anything else can change that entry's place. `None` says nothing:
    /// the entry may be in another slot.
    #[inline(always)]
    pub fn get(self, key: &[u8]) -> Option<EntryRef<'g>> {
        self.entry().filter(|e| e.has_key(key))
    }
}

/// Written on every insert/remove; only the shard's single writer touches
/// it, apart from `len` being read unlocked.
#[repr(align(128))]
struct WriteHot {
    len: AtomicUsize,
    kick_seed: AtomicUsize,
    /// Ghosts ever made: the next one's sequence number.
    ghost_seq: AtomicU64,
    /// Ghosts in the table, by the low bit of their note.
    ghosts: [AtomicUsize; 2],
    /// Buckets of the old table already moved, during a resize.
    cursor: AtomicUsize,
}

pub struct Index {
    r: ReadHot,
    w: WriteHot,
}

/// A borrowed entry, valid for the lifetime of the epoch guard it came from.
pub struct EntryRef<'g> {
    inner: ManuallyDrop<Entry>,
    _guard: PhantomData<&'g Guard>,
}

impl<'g> EntryRef<'g> {
    /// A view of `e`, which the caller has just unlinked and retires under
    /// `guard` before the view is used: the retired handle keeps the entry
    /// alive until no thread pinned now is, so the view takes no reference
    /// count.
    ///
    /// # Safety
    /// `e` must be [`retire`]d under `guard` (or kept alive some other way)
    /// for as long as `guard` lives.
    #[inline]
    pub(crate) unsafe fn unlinked(e: &Entry, _guard: &'g Guard) -> Self {
        Self {
            // SAFETY: a live entry's pointer; the `ManuallyDrop` view takes
            // no reference count, and the caller's contract keeps it alive.
            inner: ManuallyDrop::new(unsafe { Entry::from_raw(e.as_ptr()) }),
            _guard: PhantomData,
        }
    }
}

impl Deref for EntryRef<'_> {
    type Target = Entry;
    #[inline]
    fn deref(&self) -> &Entry {
        &self.inner
    }
}

/// Buckets that take `entries` before the table grows, rounded up to a power
/// of two by [`Table::new`].
fn buckets_for(entries: usize) -> usize {
    entries * 8 / MAX_LOAD_EIGHTHS / SLOTS + 1
}

impl Index {
    pub fn new() -> Self {
        Self::with_room(0)
    }

    /// An index that takes `entries` without growing: while it does, the
    /// table it outgrew is in memory as well.
    pub fn with_room(entries: usize) -> Self {
        let buckets = buckets_for(entries);
        Self {
            r: ReadHot {
                table: AtomicPtr::new(Box::into_raw(Box::new(Table::new(buckets)))),
                old: AtomicPtr::new(std::ptr::null_mut()),
                moving: AtomicU64::new(0),
                has_ttl: AtomicBool::new(false),
            },
            w: WriteHot {
                len: AtomicUsize::new(0),
                kick_seed: AtomicUsize::new(1),
                ghost_seq: AtomicU64::new(0),
                ghosts: [AtomicUsize::new(0), AtomicUsize::new(0)],
                cursor: AtomicUsize::new(0),
            },
        }
    }

    pub fn len(&self) -> usize {
        self.w.len.load(Relaxed)
    }

    /// Whether any entry written here ever had a deadline.
    #[inline]
    pub fn has_ttl(&self) -> bool {
        self.r.has_ttl.load(Relaxed)
    }

    /// Note that an entry with a deadline is written here. Stored only when
    /// it was not: the line stays shared between the cores that read it.
    #[inline]
    pub fn mark_ttl(&self) {
        if !self.has_ttl() {
            self.r.has_ttl.store(true, Relaxed);
        }
    }

    #[inline]
    fn load<'g>(&self, _guard: &'g Guard) -> &'g Table {
        // SAFETY: the table pointer is never null, and a replaced table is
        // retired through the guard.
        unsafe { &*self.r.table.load(Acquire) }
    }

    /// The outgrown table, while a resize is moving its entries.
    #[inline]
    fn load_old<'g>(&self, _guard: &'g Guard) -> Option<&'g Table> {
        let p = self.r.old.load(Acquire);
        // SAFETY: as for `load`: retired through the guard once emptied.
        (!p.is_null()).then(|| unsafe { &*p })
    }

    /// The live table, then the outgrown one while a resize is moving its
    /// entries.
    #[inline]
    fn tables<'g>(&self, guard: &'g Guard) -> impl Iterator<Item = &'g Table> {
        std::iter::once(self.load(guard)).chain(self.load_old(guard))
    }

    /// Prefetch both candidate buckets for `hash`, in both tables during a
    /// resize.
    #[inline]
    pub fn prefetch(&self, hash: u64, guard: &Guard) {
        self.load(guard).prefetch(hash);
        if let Some(o) = self.load_old(guard) {
            o.prefetch(hash);
        }
    }

    /// Prefetch the candidate entries for `hash` (buckets must be hot): the
    /// first [`WARM_LINES`] of each. Returns the slot of one of them, whose
    /// header may still be on its way: a guess at where a lookup will find
    /// its entry, for more hints (see [`Entry::prefetch_rest`]) and for the
    /// lookup itself ([`Candidate::get`]).
    #[inline(always)]
    pub fn prefetch_entries<'g>(&self, hash: u64, guard: &'g Guard) -> Option<Candidate<'g>> {
        let mut s = self.load(guard).prefetch_entries(hash);
        if let Some(o) = self.load_old(guard) {
            s = o.prefetch_entries(hash).or(s);
        }
        s.map(Candidate)
    }

    /// Where `key` is, for the writer: its slot, in the live table or,
    /// during a resize, the outgrown one, and its word.
    #[inline]
    fn locate<'g>(&self, hash: u64, key: &[u8], guard: &'g Guard) -> Option<(&'g AtomicU64, u64)> {
        self.tables(guard).find_map(|t| {
            let (b, i, w) = t.find(hash, key)?;
            Some((t.bucket(b).slot(i), w))
        })
    }

    #[inline]
    pub fn get<'g>(&self, hash: u64, key: &[u8], guard: &'g Guard) -> Option<EntryRef<'g>> {
        loop {
            let seq = self.r.moving.load(Acquire);
            let t = self.load(guard);
            let found = match self.load_old(guard) {
                Some(o) => o.find(hash, key).or_else(|| t.find(hash, key)),
                None => t.find(hash, key),
            };
            if let Some((_, _, w)) = found {
                return Some(EntryRef {
                    // SAFETY: found under the guard; the entry outlives it.
                    inner: unsafe { entry_at(w) },
                    _guard: PhantomData,
                });
            }
            fence(Acquire);
            if seq & 1 == 0 && self.r.moving.load(Relaxed) == seq {
                return None;
            }
            // A displacement overlapped the lookup; the key may have moved
            // from the bucket we read second to the one we read first.
        }
    }

    /// Insert or replace `entry`. See [`Inserted`] for what can come back.
    pub fn insert(&self, wr: &mut Writer, hash: u64, entry: Entry, guard: &Guard) -> Inserted {
        let tag = tag_of(hash);
        let mut ghost = None;
        for t in self.tables(guard) {
            match t.search(hash, entry.key()) {
                // A replacement takes the old entry's slot, in whichever
                // table.
                Search::Entry(s, old) => {
                    s.store(word(tag, entry.into_raw()), Release);
                    // SAFETY: the old handle is no longer reachable from the
                    // table.
                    return Inserted::Replaced(unsafe { entry_from_word(old) });
                }
                // During a resize the key's ghost may still be in the
                // outgrown table: that one goes before the live one's.
                Search::Ghost(s) => ghost = Some(s),
                Search::Nothing => {}
            }
        }
        let new_word = word(tag, entry.into_raw());
        // Only the tag was compared, so about one new key in ten thousand
        // finds another key's ghost.
        let ghost = ghost.map(|s| {
            let w = s.load(Relaxed);
            s.store(0, Release);
            self.forget(w);
            Ghost::new(note_of(w), age_of(w, self.w.ghost_seq.load(Relaxed)))
        });
        self.step(MIGRATE_STEP, wr, guard);
        let t = self.load(guard);
        if self.w.len.load(Relaxed) * 8 >= t.buckets.len() * SLOTS * MAX_LOAD_EIGHTHS {
            self.grow(wr, guard);
        }
        loop {
            // During a resize, entries of the key's tag still in its buckets
            // of the outgrown table move before it is placed, here and after
            // any growth below. Every entry of its hash is then in the live
            // table, where the collision rule bounds how many there are:
            // otherwise colliding keys written meanwhile could fill the live
            // table's two buckets for that hash, and an entry left behind
            // would fit nowhere, not even in a table rebuilt any number of
            // times larger. Only entries of the same tag can share a hash, so
            // most inserts look at two buckets and move nothing.
            if let Some(o) = self.load_old(guard)
                && o.holds_tag(hash)
                && !self.move_buckets_of(o, hash)
            {
                self.rebuild(wr, guard);
            }
            let t = self.load(guard);
            if self.place(t, hash, new_word, true) {
                bump(&self.w.len, 1);
                return Inserted::New(ghost);
            }
            let len = self.w.len.load(Relaxed);
            // Under half the grow threshold, a failed placement means colliding
            // hashes, not fullness: 8-slot buckets place at far higher loads.
            if len * 2 * 8 < t.buckets.len() * SLOTS * MAX_LOAD_EIGHTHS {
                // Growing would not separate these hashes, so take a home
                // bucket slot. Readers see the old word or the new one.
                let b = t.home(hash);
                let seed = next_seed(self.w.kick_seed.load(Relaxed));
                self.w.kick_seed.store(seed, Relaxed);
                let i = (seed >> 33) % SLOTS;
                let old = t.bucket(b).slot(i).swap(new_word, AcqRel);
                // A failed placement found both buckets full of entries.
                debug_assert!(is_live(old));
                // SAFETY: the old handle is no longer reachable from the table.
                return Inserted::Displaced(unsafe { entry_from_word(old) });
            }
            self.grow(wr, guard);
        }
    }

    /// Remove `key`, returning its handle.
    pub fn remove(&self, wr: &mut Writer, hash: u64, key: &[u8], guard: &Guard) -> Option<Entry> {
        self.remove_if(wr, hash, key, guard, |_| true).flatten()
    }

    /// Remove `key` if `take` says so of its entry, in one lookup: `None`
    /// if it is absent, `Some(None)` if `take` kept it, `Some(Some(e))`
    /// with its handle if removed.
    #[inline]
    pub fn remove_if(
        &self,
        wr: &mut Writer,
        hash: u64,
        key: &[u8],
        guard: &Guard,
        take: impl FnOnce(&Entry) -> bool,
    ) -> Option<Option<Entry>> {
        let (s, w) = self.locate(hash, key, guard)?;
        // SAFETY: a live entry's word, found by the writer, who alone can
        // change the slot.
        if !take(&*unsafe { entry_at(w) }) {
            return Some(None);
        }
        let e = self.unlink(s, w, 0);
        self.step(MIGRATE_STEP, wr, guard);
        Some(Some(e))
    }

    /// Remove an entry whose hash is `hash`, returning its handle. There may be
    /// another.
    pub fn remove_hash(&self, wr: &mut Writer, hash: u64, guard: &Guard) -> Option<Entry> {
        let (s, w) = self.tables(guard).find_map(|t| t.find_hash(hash))?;
        let e = self.unlink(s, w, 0);
        self.step(MIGRATE_STEP, wr, guard);
        Some(e)
    }

    /// Remove `key` only if it still maps to exactly `entry`. For an
    /// eviction, `ghost` is a note (two bits) and the slot keeps a ghost
    /// carrying it, until an insert of the same tag consumes it or an insert
    /// into the bucket needs the slot.
    pub fn remove_if_same(
        &self,
        _w: &mut Writer,
        hash: u64,
        entry: &Entry,
        ghost: Option<u8>,
        guard: &Guard,
    ) -> Option<Entry> {
        // By its address, not its key, so no entry is read. The caller's
        // handle keeps the address from being given to another entry, and an
        // entry that was replaced is in no slot.
        let w = word(tag_of(hash), entry.as_ptr());
        let s = self.tables(guard).find_map(|t| t.find_word(hash, w))?;
        let left = ghost.map_or(0, |note| {
            let seq = self.w.ghost_seq.load(Relaxed);
            self.w.ghost_seq.store(seq.wrapping_add(1), Relaxed);
            bump(&self.w.ghosts[(note & 1) as usize], 1);
            ghost_word(tag_of(hash), seq, note)
        });
        Some(self.unlink(s, w, left))
    }

    /// The entry at address `p`, if it is in the table under `hash`. Reads
    /// no entry, so `p` may point anywhere; for the shard's writer, who
    /// then knows the entry stays put.
    pub fn find_ptr<'g>(
        &self,
        _w: &mut Writer,
        hash: u64,
        p: usize,
        guard: &'g Guard,
    ) -> Option<EntryRef<'g>> {
        if p & GHOST as usize != 0 || (p as u64) & !PTR_MASK != 0 {
            return None;
        }
        let want = word(tag_of(hash), p as *const std::ffi::c_void);
        for t in self.tables(guard) {
            for b in t.pair(hash) {
                let bucket = t.bucket(b);
                for i in 0..SLOTS {
                    let w = bucket.slot(i).load(Acquire);
                    if w == want {
                        return Some(EntryRef {
                            // SAFETY: a live word, which the guard keeps alive.
                            inner: unsafe { entry_at(w) },
                            _guard: PhantomData,
                        });
                    }
                }
            }
        }
        None
    }

    /// Move up to `buckets` more buckets of a resize under way, for a
    /// thread that finishes resizes no write is moving along (a cache that
    /// is only read after growing would otherwise search two tables for
    /// good, as memcached's expansion thread prevents). Returns whether a
    /// resize is still under way.
    pub fn migrate_some(&self, wr: &mut Writer, buckets: usize, guard: &Guard) -> bool {
        self.step(buckets, wr, guard);
        self.migrating(guard)
    }

    /// Start a resize to a smaller table if this one is nearly empty
    /// ([`SPARSE`]) and not being resized. The entries move as when it grows,
    /// and the ghosts are forgotten as they are then. Returns whether it did.
    pub fn shrink(&self, _wr: &mut Writer, guard: &Guard) -> bool {
        let len = self.w.len.load(Relaxed);
        let has = self.load(guard).buckets.len();
        if self.migrating(guard) || has < buckets_for(len * SPARSE).max(MIN_BUCKETS * SPARSE) {
            return false;
        }
        self.replace(buckets_for(len * 2).max(has / SHRINK_MAX));
        true
    }

    /// Whether a resize is under way.
    pub fn migrating(&self, guard: &Guard) -> bool {
        self.load_old(guard).is_some()
    }

    /// Ghosts in the table, by the low bit of their note.
    pub fn ghosts(&self) -> [usize; 2] {
        self.w.ghosts.each_ref().map(|n| n.load(Relaxed))
    }

    /// Take the entry of the word `w` out of its slot `s`, leaving `left`
    /// there (0 or a ghost).
    #[inline]
    fn unlink(&self, s: &AtomicU64, w: u64, left: u64) -> Entry {
        s.store(left, Release);
        bump(&self.w.len, -1);
        // SAFETY: unlinked; caller retires or keeps the handle.
        unsafe { entry_from_word(w) }
    }

    /// Count a ghost that is leaving the table.
    #[inline]
    fn forget(&self, ghost: u64) {
        bump(&self.w.ghosts[(note_of(ghost) & 1) as usize], -1);
    }

    /// A slot of `b` for a new word: an empty one, else the oldest ghost,
    /// which is forgotten. The caller stores into it. Neither search
    /// branches on what a slot holds, which on the random buckets inserts
    /// land in the predictor cannot guess.
    ///
    /// Empty slots are the words with the tag 0, which no entry and no ghost
    /// has. One [`matches`](Bucket::matches) finds the first one.
    fn claim(&self, b: &Bucket) -> Option<usize> {
        let empty = b.matches(0);
        if empty != 0 {
            return Some(empty.trailing_zeros() as usize / 2);
        }
        // The oldest ghost, first of equals: a running maximum of every
        // slot's age plus one (a ghost whose age wrapped to 0 still counts),
        // zeroed for words that are not ghosts, so a bucket with no ghost
        // ends at 0. Without the `Option` a loop over the ghosts alone
        // carries, a bucket of ghosts takes half the time.
        //
        // The slot goes below its age, the first one highest, for the maximum
        // to be of one number: of two, the compiler makes it a branch.
        let now = self.w.ghost_seq.load(Relaxed);
        let mut most = 0;
        for (i, s) in b.0.iter().enumerate() {
            let w = s.load(Relaxed);
            let age = (age_of(w, now) + 1) & (w & GHOST).wrapping_neg();
            most = most.max(age * SLOTS as u64 + (SLOTS - 1 - i) as u64);
        }
        if most < SLOTS as u64 {
            return None;
        }
        let oldest = SLOTS - 1 - most as usize % SLOTS;
        self.forget(b.slot(oldest).load(Relaxed));
        Some(oldest)
    }

    /// Cuckoo placement of a fresh word. In a `published` table, one readers
    /// can see, the moves are bracketed with the `moving` seqlock, so that a
    /// reader never misses a present key.
    fn place(&self, t: &Table, hash: u64, new_word: u64, published: bool) -> bool {
        let [b1, b2] = t.pair(hash);
        for b in [b1, b2] {
            let bucket = t.bucket(b);
            if let Some(i) = self.claim(bucket) {
                bucket.slot(i).store(new_word, Release);
                return true;
            }
        }
        let Some((path, dest)) = self.find_path(t, b1, b2) else {
            return false;
        };
        // Apply the path backwards, last hop first, so every slot is copied
        // out before it is overwritten.
        let shift = || {
            let (mut db, mut di) = dest;
            for &(sb, si) in path.iter().rev() {
                let w = t.bucket(sb).slot(si).load(Relaxed);
                t.bucket(db).slot(di).store(w, Release);
                (db, di) = (sb, si);
            }
            t.bucket(db).slot(di).store(new_word, Release);
        };
        if published {
            self.moving(shift);
        } else {
            shift();
        }
        true
    }

    /// Run `f`, which moves published entries or tables: a reader that
    /// misses meanwhile retries.
    fn moving<R>(&self, f: impl FnOnce() -> R) -> R {
        self.r.moving.fetch_add(1, Relaxed);
        fence(Release);
        let out = f();
        self.r.moving.fetch_add(1, Release);
        out
    }

    /// Random walk from one of the candidate buckets to a bucket with a
    /// free slot. Every bucket on the way is full of entries: the walk only
    /// moves on from a bucket [`claim`](Self::claim) found nothing in. The
    /// path must not revisit a slot: applying it backwards would then read
    /// a slot already overwritten by a later hop and file that entry under
    /// a bucket it does not hash to, losing it. A walk that loops is
    /// abandoned and retried with a fresh seed.
    fn find_path(&self, t: &Table, b1: usize, b2: usize) -> Option<(Vec<Slot>, Slot)> {
        let mut seed = self.w.kick_seed.load(Relaxed);
        let mut path: Vec<Slot> = Vec::with_capacity(16);
        let mut found = None;
        'walk: for _ in 0..MAX_WALKS {
            path.clear();
            let mut b = if seed & 1 == 0 { b1 } else { b2 };
            for _ in 0..MAX_KICKS {
                seed = next_seed(seed);
                let i = (seed >> 33) % SLOTS;
                if path.contains(&(b, i)) {
                    continue 'walk;
                }
                let w = t.bucket(b).slot(i).load(Relaxed);
                path.push((b, i));
                let next = t.alt(b, tag_of_word(w));
                if let Some(j) = self.claim(t.bucket(next)) {
                    found = Some((next, j));
                    break 'walk;
                }
                b = next;
            }
        }
        self.w.kick_seed.store(seed, Relaxed);
        found.map(|dest| (path, dest))
    }

    /// Start a resize: the live table is replaced by one twice its size at
    /// once, and the old one stays readable while [`migrate`](Self::migrate)
    /// moves its entries over, a few buckets per write, as memcached's
    /// hash table expands. A table that doubles all at once holds the
    /// shard's writers for as long as it takes to place every entry, a miss
    /// on each one's header: half a second at 7M entries. A resize already
    /// under way is finished first.
    fn grow(&self, wr: &mut Writer, guard: &Guard) {
        if !self.migrate(usize::MAX, guard) {
            return self.rebuild(wr, guard);
        }
        self.replace(self.load(guard).buckets.len() * 2);
    }

    /// Have an empty table of `buckets` buckets or more for the live one, whose
    /// entries [`migrate`](Self::migrate) then moves. Not during a resize.
    fn replace(&self, buckets: usize) {
        let old = self.r.table.load(Acquire);
        let fresh = Box::into_raw(Box::new(Table::new(buckets)));
        self.w.cursor.store(0, Relaxed);
        self.moving(|| {
            self.r.old.store(old, Release);
            self.r.table.store(fresh, Release);
        });
    }

    /// [`migrate`](Self::migrate) `buckets` buckets, and if an entry finds
    /// no place, [`rebuild`](Self::rebuild) at once: a resize left stuck
    /// would have every later write try that entry again, and every lookup
    /// search two tables, until the next growth.
    fn step(&self, buckets: usize, wr: &mut Writer, guard: &Guard) {
        if !self.migrate(buckets, guard) {
            self.rebuild(wr, guard);
        }
    }

    /// Move the buckets of `hash` in the outgrown table `o` to the live
    /// one, out of turn (the step that reaches them later finds them empty).
    /// Returns false if an entry found no place.
    fn move_buckets_of(&self, o: &Table, hash: u64) -> bool {
        let t = self.r.table.load(Relaxed);
        // SAFETY: the live table, which only this writer replaces.
        let t = unsafe { &*t };
        let [b1, b2] = o.pair(hash);
        self.moving(|| self.move_bucket(o, t, b1) && self.move_bucket(o, t, b2))
    }

    /// Move up to `buckets` buckets of the outgrown table to the live one,
    /// from where the last call stopped; past its end, retire it. Ghosts
    /// stay behind: where one belongs in the new table depends on hash bits
    /// its slot does not hold. Returns false if an entry found no place,
    /// which leaves every entry in one table or the other.
    fn migrate(&self, buckets: usize, guard: &Guard) -> bool {
        let Some(o) = self.load_old(guard) else {
            return true;
        };
        let t = self.load(guard);
        let from = self.w.cursor.load(Relaxed);
        let to = from.saturating_add(buckets).min(o.buckets.len());
        // The pointer as stored, for `Retired`: one made from the `&Table`
        // would only grant shared access, not the `Box`'s to free it.
        let old = self.r.old.load(Relaxed);
        // One bracket over the step.
        let moved = self.moving(|| {
            let stuck = (from..to).find(|&b| !self.move_bucket(o, t, b));
            let moved = stuck.unwrap_or(to);
            self.w.cursor.store(moved, Relaxed);
            if moved == o.buckets.len() {
                self.r.old.store(std::ptr::null_mut(), Release);
            }
            moved
        });
        if moved == o.buckets.len() {
            // Empty of entries now; readers may still borrow it.
            o.owns.store(false, Relaxed);
            // SAFETY: unlinked above; dropping it later frees only the array.
            unsafe { guard.defer_drop_shared(Retired(old)) };
        }
        moved == to
    }

    /// Move bucket `b` of the outgrown table `o` to the live table `t`,
    /// dropping its ghosts. Returns false if an entry found no place: the
    /// slots before it are empty then, and it and the rest are as they were.
    fn move_bucket(&self, o: &Table, t: &Table, b: usize) -> bool {
        o.prefetch_ahead(b);
        for s in &o.bucket(b).0 {
            let w = s.load(Relaxed);
            if w == 0 {
                continue;
            }
            if w & GHOST == 0 {
                // SAFETY: entry alive; we only read its hash.
                let e = unsafe { entry_at(w) };
                if !self.place(t, e.hash(), w, false) {
                    return false;
                }
            } else {
                self.forget(w);
            }
            s.store(0, Release);
        }
        true
    }

    /// Place every entry of both tables into one new table, twice the live
    /// one's size or more, all at once: for a resize whose entries do not
    /// fit the table it is moving them to, which colliding hashes can make.
    /// Hashes that collide at every size would fit no table: an entry that
    /// finds no place in one under half the load it grows at leaves the index
    /// ([`Writer::stranded`]), as [`insert`](Self::insert) displaces one then.
    #[cold]
    fn rebuild(&self, wr: &mut Writer, guard: &Guard) {
        let tables: Vec<&Table> = self.tables(guard).collect();
        // The pointers as stored, in the same order, for `Retired` (see
        // `migrate`).
        let stored: Vec<*mut Table> = [self.r.table.load(Relaxed), self.r.old.load(Relaxed)]
            .into_iter()
            .filter(|p| !p.is_null())
            .collect();
        debug_assert!(
            tables
                .iter()
                .zip(&stored)
                .all(|(&t, &p)| std::ptr::eq(t, p))
        );
        let mut n = tables[0].buckets.len() * 2;
        let len = self.w.len.load(Relaxed);
        'retry: loop {
            let mut fresh = Table::new(n);
            let sparse = len * 2 * 8 < fresh.buckets.len() * SLOTS * MAX_LOAD_EIGHTHS;
            let mut stranded = Vec::new();
            for t in &tables {
                for (i, b) in t.buckets.iter().enumerate() {
                    t.prefetch_ahead(i);
                    for s in &b.0 {
                        let w = s.load(Relaxed);
                        if is_live(w) {
                            // SAFETY: entry alive; we only read its hash.
                            let e = unsafe { entry_at(w) };
                            if !self.place(&fresh, e.hash(), w, false) {
                                if sparse {
                                    stranded.push(w);
                                    continue;
                                }
                                // The handles placed so far still belong to
                                // the old tables.
                                *fresh.owns.get_mut() = false;
                                n *= 2;
                                continue 'retry;
                            }
                        }
                    }
                }
            }
            let fresh = Box::into_raw(Box::new(fresh));
            self.moving(|| {
                self.r.table.store(fresh, Release);
                self.r.old.store(std::ptr::null_mut(), Release);
            });
            self.w.ghosts[0].store(0, Relaxed);
            self.w.ghosts[1].store(0, Relaxed);
            bump(&self.w.len, -(stranded.len() as isize));
            // SAFETY: in neither the new table nor, once retired, the old
            // ones, which give up their handles below.
            wr.stranded
                .extend(stranded.into_iter().map(|w| unsafe { entry_from_word(w) }));
            for (t, p) in tables.into_iter().zip(stored) {
                // As `move_bucket` leaves the slots it moves: a word in a
                // slot is an entry the index holds (see `Candidate::get`).
                for s in t.buckets.iter().flat_map(|b| &b.0) {
                    s.store(0, Release);
                }
                // Readers may still borrow it; its handles moved to `fresh`.
                t.owns.store(false, Relaxed);
                // SAFETY: unlinked above; dropping it later frees only the
                // bucket array.
                unsafe { guard.defer_drop_shared(Retired(p)) };
            }
            return;
        }
    }
}

/// A table unlinked by a resize. It stays a raw pointer until it is
/// dropped: a `Box` would assert unique access while readers still borrow
/// the table.
struct Retired(*mut Table);

// SAFETY: a `Table` is `Send`, and this is the last handle to it.
unsafe impl Send for Retired {}

impl Retire for Retired {}

impl Drop for Retired {
    fn drop(&mut self) {
        // SAFETY: from `Box::into_raw`; the collector drops this
        // once no reader can hold the table.
        drop(unsafe { Box::from_raw(self.0) });
    }
}

impl Drop for Index {
    fn drop(&mut self) {
        // SAFETY: no readers can exist while we hold `&mut self`, and the
        // table pointer is never null. During a resize each entry is in one
        // of the two tables, and each drops its own.
        drop(unsafe { Box::from_raw(*self.r.table.get_mut()) });
        let old = *self.r.old.get_mut();
        if !old.is_null() {
            // SAFETY: as above.
            drop(unsafe { Box::from_raw(old) });
        }
    }
}

/// Add `delta` to a count only the shard's writer changes: a load and a
/// store, not a locked add, which would be a full barrier inside the
/// writer's critical section.
#[inline(always)]
fn bump(count: &AtomicUsize, delta: isize) {
    count.store(count.load(Relaxed).wrapping_add_signed(delta), Relaxed);
}

#[inline]
fn prefetch_line<T>(p: &T) {
    prefetch_addr(p as *const T as *const u8);
}

#[inline]
pub(super) fn prefetch_addr(p: *const u8) {
    #[cfg(target_arch = "x86_64")]
    // SAFETY: prefetch is a hint; it never faults or dereferences.
    unsafe {
        std::arch::x86_64::_mm_prefetch(p as *const i8, std::arch::x86_64::_MM_HINT_T0);
    }
    // The intrinsic for it is not stable; Miri knows no assembly.
    #[cfg(all(target_arch = "aarch64", not(miri)))]
    // SAFETY: as above: `prfm` is a hint, and one to an address that is not
    // mapped does nothing.
    unsafe {
        std::arch::asm!(
            "prfm pldl1keep, [{}]",
            in(reg) p,
            options(nostack, preserves_flags, readonly),
        );
    }
    #[cfg(not(any(target_arch = "x86_64", all(target_arch = "aarch64", not(miri)))))]
    let _ = p;
}

/// Retire an entry handle: it is dropped once every current reader unpins.
#[cfg(test)]
pub fn retire(entry: Entry, guard: &Guard) {
    // SAFETY: the caller unlinked it; dropping a handle later is sound.
    unsafe { guard.defer_drop(entry) }
}

impl Retire for Entry {}
impl Retire for Both {}

/// [`retire`] for both of the shard's handles to an entry at once.
#[inline]
pub(super) fn retire_both(entry: Both, guard: &Guard) {
    // SAFETY: as in `retire`.
    unsafe { guard.defer_drop(entry) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::epoch;

    fn h(k: &[u8]) -> u64 {
        use std::hash::{BuildHasher, Hasher};
        let mut s = rapidhash::fast::SeedableState::fixed().build_hasher();
        s.write(k);
        s.finish()
    }

    fn e(k: &str, v: &str) -> Entry {
        Entry::new(k.as_bytes(), v.as_bytes(), h(k.as_bytes()), 0)
    }

    fn insert(idx: &Index, w: &mut Writer, k: &str, v: &str, g: &Guard) -> Inserted {
        idx.insert(w, h(k.as_bytes()), e(k, v), g)
    }

    fn remove(idx: &Index, w: &mut Writer, k: &str, g: &Guard) -> Option<Entry> {
        idx.remove(w, h(k.as_bytes()), k.as_bytes(), g)
    }

    fn get<'g>(idx: &Index, k: &str, g: &'g Guard) -> Option<EntryRef<'g>> {
        idx.get(h(k.as_bytes()), k.as_bytes(), g)
    }

    /// `matches` agrees with a compare per slot over every slot position,
    /// for tags with either sign and one bit apart, entries and ghosts, and
    /// empty slots.
    #[cfg(target_arch = "x86_64")]
    #[test]
    fn bucket_matches_is_a_compare_per_slot() {
        let want_tag = 0x8001;
        let kinds = [
            0,
            word(want_tag, 0x7f00_0000_1000 as *const _),
            word(want_tag, 0x0000_0000_0008 as *const _),
            word(want_tag ^ 1, 0x7f00_0000_1000 as *const _),
            word(want_tag ^ 0x8000, 0x1000 as *const _),
            word(0xffff, 0xffff_ffff_fff8 as *const _),
            ghost_word(want_tag, SEQ_MASK, 3),
            ghost_word(want_tag, 0, 0),
        ];
        let mut seed = 1;
        let mut last = Bucket([const { AtomicU64::new(0) }; SLOTS]);
        for _ in 0..10_000 {
            let b = Bucket(std::array::from_fn(|_| {
                seed = next_seed(seed);
                AtomicU64::new(kinds[(seed >> 40) % kinds.len()])
            }));
            let slots = |is: &dyn Fn(u64) -> bool| {
                (0..SLOTS).fold(0, |m, i| {
                    m | (is(b.slot(i).load(Relaxed)) as u32) << (2 * i)
                })
            };
            for tag in [want_tag, want_tag ^ 1, want_tag ^ 0x8000, 0xffff, 0x7fff] {
                assert_eq!(b.matches(tag), slots(&|w| tag_of_word(w) == tag));
            }
            // `claim` reads the empty slots as those with the tag 0.
            assert_eq!(b.matches(0), slots(&|w| w == 0));
            // A mask of two buckets has a bit a slot, the first's lower.
            let dense = |m: u32| (0..SLOTS).fold(0, |d, i| d | (m >> (2 * i) & 1) << i);
            assert_eq!(
                Bucket::matches_either(&b, &last, want_tag),
                dense(b.matches(want_tag)) | dense(last.matches(want_tag)) << SLOTS
            );
            last = b;
        }
    }

    /// Keys crafted to share buckets at every table size, written while a
    /// resize is under way, do not grow the table without bound.
    #[test]
    fn colliding_groups_written_during_a_resize_stay_bounded() {
        // Small pages for the tables, if nothing used the slab yet.
        crate::slab::use_small_units();
        let idx = Index::new();
        let mut w = Writer::new();
        let put = |w: &mut Writer, n: u64, hash: u64| {
            let g = epoch::pin();
            let e = Entry::new(&n.to_le_bytes(), b"", hash, 0);
            match idx.insert(w, hash, e, &g) {
                Inserted::New(_) => {}
                Inserted::Replaced(o) | Inserted::Displaced(o) => retire(o, &g),
            }
            while let Some(o) = w.stranded() {
                retire(o, &g);
            }
        };
        let far = |tag: u64| (tag * 0x9E37_79B9) & 0xffff_ffff | 1;
        // Tag `c` of home 0 lives in buckets 0 and `far(c)`; keys of home
        // `far(c)` share the second with it at any size of the table.
        let c = (2..).find(|&t| far(t) & 255 > 200).unwrap();
        let mut n = 0;
        for i in 0..16 {
            n += 1;
            put(&mut w, n, i << 48 | c << 32);
        }
        // Fill the table until a resize to 512 buckets starts.
        while !idx.migrating(&epoch::pin()) || idx.load(&epoch::pin()).buckets.len() < 512 {
            n += 1;
            let hash = h(&n.to_le_bytes());
            put(&mut w, n, hash);
        }
        // Two more groups fill those buckets of the new table.
        for i in 0..200 {
            n += 1;
            let hash = if i % 2 == 0 {
                0x101 << 32
            } else {
                0x202 << 32 | far(c)
            };
            put(&mut w, n, i << 48 | hash);
        }
        let g = epoch::pin();
        let buckets = idx.load(&g).buckets.len();
        assert!(
            buckets <= 2048,
            "{buckets} buckets for {} entries",
            idx.len()
        );
    }

    /// `claim` takes the first empty slot, else the oldest ghost (the
    /// first of equals), else nothing: as a compare per slot does, on
    /// buckets of empty slots, entries and ghosts of every age, including
    /// ages that wrap to 0 and the oldest there is.
    #[test]
    fn claim_takes_an_empty_slot_else_the_oldest_ghost() {
        fn reference(b: &Bucket, now: u64) -> Option<usize> {
            if let Some(i) = (0..SLOTS).find(|&i| b.slot(i).load(Relaxed) == 0) {
                return Some(i);
            }
            let mut oldest: Option<(usize, u64)> = None;
            for i in 0..SLOTS {
                let w = b.slot(i).load(Relaxed);
                if w & GHOST != 0 && oldest.is_none_or(|(_, a)| age_of(w, now) > a) {
                    oldest = Some((i, age_of(w, now)));
                }
            }
            oldest.map(|o| o.0)
        }
        let idx = Index::new();
        let now = 1000;
        idx.w.ghost_seq.store(now, Relaxed);
        let seqs = [now, now - 1, now - 2, now - 500, now.wrapping_sub(SEQ_MASK)];
        let mut seed = 3;
        for round in 0..20_000 {
            let b = Bucket(std::array::from_fn(|_| {
                seed = next_seed(seed);
                let r = seed >> 33;
                // Few empty slots, so most buckets reach the ghost scan.
                AtomicU64::new(match r % 16 {
                    0 if round % 2 == 0 => 0,
                    0..=7 => ghost_word(0x8001, seqs[(r >> 8) % seqs.len()], (r >> 4) as u8 & 3),
                    _ => word(0x8001, 0x7f00_0000_1000 as *const _),
                })
            }));
            assert_eq!(idx.claim(&b), reference(&b, now));
        }
    }

    #[test]
    fn insert_get_remove_and_grow() {
        let idx = Index::new();
        let mut w = Writer::new();
        let g = epoch::pin();
        for i in 0..5000 {
            let k = format!("key{i}");
            assert!(
                idx.insert(&mut w, h(k.as_bytes()), e(&k, &i.to_string()), &g)
                    .is_new()
            );
        }
        assert_eq!(idx.len(), 5000);
        for i in 0..5000 {
            let k = format!("key{i}");
            let got = get(&idx, &k, &g).expect("present");
            assert_eq!(got.value(), i.to_string().as_bytes());
        }
        assert!(idx.get(h(b"nope"), b"nope", &g).is_none());
        let old = idx
            .insert(&mut w, h(b"key7"), e("key7", "new"), &g)
            .replaced()
            .expect("replaced");
        assert_eq!(old.value(), b"7");
        assert_eq!(idx.get(h(b"key7"), b"key7", &g).unwrap().value(), b"new");
        assert_eq!(idx.len(), 5000);
        for i in 0..5000 {
            let k = format!("key{i}");
            assert!(remove(&idx, &mut w, &k, &g).is_some());
        }
        assert_eq!(idx.len(), 0);
        assert!(idx.remove(&mut w, h(b"key1"), b"key1", &g).is_none());
    }

    /// A small table at maximum load makes the displacement walk long
    /// enough to revisit slots; every key inserted must stay reachable.
    #[test]
    fn churn_at_full_load_loses_nothing() {
        let idx = Index::new();
        let mut w = Writer::new();
        let g = epoch::pin();
        let live = MIN_BUCKETS * SLOTS * MAX_LOAD_EIGHTHS / 8 - 8;
        let mut next = 0usize;
        let mut keys: Vec<usize> = (0..live)
            .map(|_| {
                next += 1;
                next - 1
            })
            .collect();
        for &id in &keys {
            let k = format!("c{id}");
            assert!(insert(&idx, &mut w, &k, "v", &g).is_new());
        }
        let mut seed = 12345u64;
        for _ in 0..1_000_000 {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            let i = seed as usize % keys.len();
            let k = format!("c{}", keys[i]);
            let old = remove(&idx, &mut w, &k, &g);
            assert!(old.is_some(), "lost {k}");
            keys[i] = next;
            next += 1;
            let k = format!("c{}", keys[i]);
            assert!(insert(&idx, &mut w, &k, "v", &g).is_new());
        }
        assert_eq!(idx.len(), keys.len());
    }

    #[test]
    fn remove_if_same_checks_identity() {
        let idx = Index::new();
        let mut w = Writer::new();
        let g = epoch::pin();
        let a = e("k", "a");
        let a2 = a.clone();
        idx.insert(&mut w, h(b"k"), a, &g);
        let b = e("k", "b");
        let old = idx
            .insert(&mut w, h(b"k"), b.clone(), &g)
            .replaced()
            .unwrap();
        assert!(
            idx.remove_if_same(&mut w, h(b"k"), &a2, None, &g).is_none(),
            "stale handle must not remove"
        );
        assert!(idx.remove_if_same(&mut w, h(b"k"), &b, None, &g).is_some());
        drop(old);
        assert_eq!(idx.len(), 0);
    }

    /// Run `churn` on an index holding 200 `stable{i}` keys while four
    /// threads read those keys over and over, each calling `also` after
    /// every one. Returns the index once the readers have stopped.
    fn with_readers(
        also: fn(&Index, usize, &Guard),
        churn: impl FnOnce(&Index, &mut Writer),
    ) -> std::sync::Arc<Index> {
        use std::sync::Arc;
        let idx = Arc::new(Index::new());
        let stop = Arc::new(AtomicBool::new(false));
        let mut w = Writer::new();
        {
            let g = epoch::pin();
            for i in 0..200 {
                let k = format!("stable{i}");
                insert(&idx, &mut w, &k, "stable", &g);
            }
        }
        let readers: Vec<_> = (0..4)
            .map(|_| {
                let (idx, stop) = (idx.clone(), stop.clone());
                std::thread::spawn(move || {
                    let mut n = 0u64;
                    while !stop.load(Relaxed) {
                        let g = epoch::pin();
                        for i in 0..200 {
                            let k = format!("stable{i}");
                            let got = get(&idx, &k, &g).expect("lost");
                            assert_eq!(got.value(), b"stable");
                            also(&idx, i, &g);
                            n += 1;
                        }
                    }
                    n
                })
            })
            .collect();
        churn(&idx, &mut w);
        stop.store(true, Relaxed);
        for r in readers {
            assert!(r.join().unwrap() > 0);
        }
        idx
    }

    #[test]
    fn concurrent_readers_never_miss_present_keys() {
        with_readers(
            |_, _, _| {},
            |idx, w| {
                for round in 0..20 {
                    let g = epoch::pin();
                    for i in 0..2000 {
                        let k = format!("churn{round}-{i}");
                        insert(idx, w, &k, "x", &g);
                    }
                    for i in 0..2000 {
                        let k = format!("churn{round}-{i}");
                        if let Some(old) = remove(idx, w, &k, &g) {
                            retire(old, &g);
                        }
                    }
                }
            },
        );
    }

    /// Few entries left of many are moved to a smaller table, with readers at
    /// them and writes in between, and it can grow again.
    #[test]
    #[cfg_attr(miri, ignore = "slow: thousands of entries, three times over")]
    fn a_nearly_empty_table_shrinks() {
        with_readers(
            |_, _, _| {},
            |idx, w| {
                let n = 60_000;
                let k = |i: usize| format!("k{i}");
                let buckets = || idx.load(&epoch::pin()).buckets.len();
                let mut small = usize::MAX;
                for _ in 0..3 {
                    for i in 0..n {
                        let g = epoch::pin();
                        assert!(!idx.shrink(w, &g), "at {i}");
                        insert(idx, w, &k(i), "x", &g);
                    }
                    while idx.migrate_some(w, 64, &epoch::pin()) {}
                    let full = buckets();
                    assert!(!idx.shrink(w, &epoch::pin()), "it is full");
                    for i in 0..n {
                        let g = epoch::pin();
                        let old = remove(idx, w, &k(i), &g);
                        retire(old.unwrap(), &g);
                    }
                    assert!(idx.shrink(w, &epoch::pin()));
                    let mut i = 0;
                    while idx.migrate_some(w, 8, &epoch::pin()) {
                        let g = epoch::pin();
                        assert!(!idx.shrink(w, &g), "one resize at a time");
                        insert(idx, w, &k(i), "y", &g);
                        i += 1;
                    }
                    assert!(buckets() * SPARSE / 4 <= full, "{} of {full}", buckets());
                    assert!(!idx.shrink(w, &epoch::pin()), "it is small");
                    assert_eq!(idx.len(), 200 + i);
                    let g = epoch::pin();
                    for i in 0..i {
                        let got = get(idx, &k(i), &g);
                        assert_eq!(got.expect("lost").value(), b"y");
                    }
                    small = small.min(buckets());
                }
                assert!(small < n / SLOTS);
            },
        );
    }

    /// Entries that come back while the table shrinks, which nothing but they
    /// move along: none of them has the whole of it to do.
    #[test]
    #[cfg_attr(miri, ignore = "slow: hundreds of thousands of entries")]
    fn entries_that_come_back_share_the_work_of_shrinking() {
        let (idx, w) = (Index::new(), &mut Writer::new());
        let k = |i: usize| format!("k{i}");
        let put = |w: &mut _, i| {
            let g = epoch::pin();
            insert(&idx, w, &k(i), "x", &g);
        };
        let n = 100_000;
        (0..n).for_each(|i| put(w, i));
        while idx.migrate_some(w, 64, &epoch::pin()) {}
        let full = idx.load(&epoch::pin()).buckets.len();
        for i in 0..n {
            let g = epoch::pin();
            let old = remove(&idx, w, &k(i), &g);
            retire(old.unwrap(), &g);
        }
        assert!(idx.shrink(w, &epoch::pin()));
        let left = || idx.load_old(&epoch::pin()).map(|o| o.buckets.len());
        for i in 0.. {
            let (from, was) = (idx.w.cursor.load(Relaxed), left());
            put(w, i);
            let moved = match left() == was {
                true => idx.w.cursor.load(Relaxed) - from,
                false => full - from,
            };
            assert!(moved <= MIGRATE_STEP, "{moved} of {full} by one");
            if !idx.migrating(&epoch::pin()) {
                break;
            }
        }
    }

    /// Keys with one and the same 64-bit hash (what an attacker who knew the
    /// hash key would aim for) fill their two buckets and then displace one
    /// another; the table never grows for them.
    #[test]
    fn colliding_hashes_displace_instead_of_growing() {
        let idx = Index::new();
        let mut w = Writer::new();
        let g = epoch::pin();
        let hash = 0x0123_4567_89AB_CDEFu64;
        let (mut new, mut displaced) = (0, 0);
        for i in 0..1000 {
            let k = format!("col{i}");
            match idx.insert(&mut w, hash, Entry::new(k.as_bytes(), b"v", hash, 0), &g) {
                Inserted::New(_) => new += 1,
                Inserted::Displaced(old) => {
                    displaced += 1;
                    retire(old, &g);
                }
                Inserted::Replaced(_) => panic!("distinct keys"),
            }
            assert!(
                idx.get(hash, k.as_bytes(), &g).is_some(),
                "newest key resident"
            );
        }
        assert_eq!(new, 2 * SLOTS, "both candidate buckets fill first");
        assert_eq!(displaced, 1000 - 2 * SLOTS);
        assert_eq!(idx.len(), 2 * SLOTS);
        assert_eq!(idx.load(&g).buckets.len(), MIN_BUCKETS, "no growth");
        g.flush();
    }

    /// Keys that all share one tag still fill the table to its load limit
    /// and grow it: the guard only stops growth that collisions cause.
    #[test]
    fn shared_tags_still_grow_at_full_load() {
        let idx = Index::new();
        let mut w = Writer::new();
        let g = epoch::pin();
        let n = 4 * MIN_BUCKETS * SLOTS;
        for i in 0..n {
            let k = format!("k{i}");
            let hash = (0xBEEFu64 << 32) | ((i as u64).wrapping_mul(0x9E37_79B9) & 0xFFFF_FFFF);
            assert!(
                idx.insert(&mut w, hash, Entry::new(k.as_bytes(), b"v", hash, 0), &g)
                    .is_new()
            );
        }
        assert_eq!(idx.len(), n);
        assert!(idx.load(&g).buckets.len() >= 4 * MIN_BUCKETS);
    }

    /// A hash whose home bucket (in a table of any size up to 2^32 buckets)
    /// is `bucket` and whose tag is `tag`.
    fn hash_in(bucket: u32, tag: u16) -> u64 {
        ((tag as u64) << 32) | bucket as u64
    }

    fn at(k: &str, hash: u64) -> Entry {
        Entry::new(k.as_bytes(), b"v", hash, 0)
    }

    /// Ghost words actually in the table, by the low bit of their note.
    fn count_ghosts(idx: &Index, g: &Guard) -> [usize; 2] {
        let mut n = [0; 2];
        for t in idx.tables(g) {
            for b in t.buckets.iter() {
                for s in &b.0 {
                    let w = s.load(Relaxed);
                    if w & GHOST != 0 {
                        n[(note_of(w) & 1) as usize] += 1;
                    }
                }
            }
        }
        n
    }

    /// Readers keep finding every present key while the index doubles
    /// again and again, its entries moved a few buckets per write.
    #[test]
    fn concurrent_readers_never_miss_keys_while_it_grows() {
        let idx = with_readers(
            |_, _, _| {},
            |idx, w| {
                let g = epoch::pin();
                for i in 0..60_000 {
                    let k = format!("grow{i}");
                    insert(idx, w, &k, "x", &g);
                    if i % 3 == 0 {
                        let k = format!("grow{}", i / 2);
                        if let Some(old) = remove(idx, w, &k, &g) {
                            retire(old, &g);
                        }
                    }
                }
            },
        );
        let g = epoch::pin();
        assert!(idx.load(&g).buckets.len() >= 8 * MIN_BUCKETS);
    }

    /// Start a resize in `idx`, after putting a key of hash `hash` in the
    /// table that is about to be outgrown; returns that key's entry, still
    /// in the outgrown table.
    fn resize_with(idx: &Index, w: &mut Writer, hash: u64, g: &Guard) -> Entry {
        let k1 = Entry::new(b"k1", b"v", hash, 0);
        idx.insert(w, hash, k1.clone(), g);
        let mut i = 0;
        while idx.load_old(g).is_none() {
            let k = format!("fill{i}");
            insert(idx, w, &k, "v", g);
            i += 1;
        }
        let o = idx.load_old(g).unwrap();
        assert!(o.find(hash, b"k1").is_some(), "k1 not moved yet");
        k1
    }

    /// Keys of one hash written during a resize, while an entry of that
    /// hash is still in the outgrown table: that entry moves before them,
    /// so the collision rule bounds them all together, and the resize
    /// finishes. Before, the live table's two buckets filled with the new
    /// keys, the old entry fitted nowhere, and a rebuild could not fit it
    /// either however large it made the table.
    #[test]
    fn colliding_keys_written_during_a_resize_do_not_strand_an_entry() {
        let idx = Index::new();
        let mut w = Writer::new();
        let g = epoch::pin();
        // The table doubles from 64 buckets at 448 entries: the key goes in
        // the 128-bucket table's last bucket, which the resize to 256 moves
        // last.
        let mut i = 0;
        while idx.load(&g).buckets.len() < 2 * MIN_BUCKETS || idx.load_old(&g).is_some() {
            let k = format!("pre{i}");
            insert(&idx, &mut w, &k, "v", &g);
            i += 1;
        }
        let hash = (0xC0DE << 32) | (idx.load(&g).buckets.len() as u64 - 1);
        let k1 = resize_with(&idx, &mut w, hash, &g);
        let mut displaced = 0;
        for i in 0..40 {
            let k = format!("col{i}");
            if let Inserted::Displaced(old) =
                idx.insert(&mut w, hash, Entry::new(k.as_bytes(), b"v", hash, 0), &g)
            {
                displaced += 1;
                retire(old, &g);
            }
        }
        assert!(displaced > 0, "the run of one hash was bounded");
        while idx.migrating(&g) {
            let k = format!("more{i}");
            insert(&idx, &mut w, &k, "v", &g);
            i += 1;
        }
        let live = idx
            .tables(&g)
            .flat_map(|t| t.buckets.iter())
            .flat_map(|b| b.0.iter())
            .filter(|s| is_live(s.load(Relaxed)))
            .count();
        assert_eq!(live, idx.len());
        drop(k1);
        g.flush();
    }

    /// A resize step whose entry finds no place rebuilds the index at once
    /// rather than leave the resize stuck: here the live table's two
    /// buckets for the entry are full of entries that share them but not
    /// its whole hash, so a larger table separates them.
    #[test]
    fn a_stuck_resize_step_rebuilds_at_once() {
        let idx = Index::new();
        let mut w = Writer::new();
        let g = epoch::pin();
        let tag = 0xBEEFu16;
        // The last bucket of the table about to be outgrown (64 buckets).
        let hash = (u64::from(tag) << 32) | (MIN_BUCKETS as u64 - 1);
        let k1 = resize_with(&idx, &mut w, hash, &g);
        let (o, t) = (idx.load_old(&g).unwrap(), idx.load(&g));
        // Fill the live table's two buckets for `hash` with entries of a
        // hash that shares them, and differs in the bit a doubling adds.
        let other = hash | t.buckets.len() as u64;
        let b1 = t.home(hash);
        let mut held = Vec::new();
        for b in [b1, t.alt(b1, tag)] {
            for s in &t.bucket(b).0 {
                if s.load(Relaxed) == 0 {
                    let k = format!("pair{}", held.len());
                    let en = Entry::new(k.as_bytes(), b"v", other, 0);
                    s.store(word(tag, en.clone().into_raw()), Release);
                    bump(&idx.w.len, 1);
                    held.push((k, en));
                }
            }
        }
        assert!(held.len() >= SLOTS, "the pair was mostly empty");
        // Let the resize reach k1's bucket, then write something unrelated.
        let (b, _, _) = o.find(hash, b"k1").unwrap();
        idx.w.cursor.store(b, Relaxed);
        let len = idx.len();
        // A lookup is under way, begun before the rebuild.
        let at = idx.prefetch_entries(hash, &g).expect("k1's slot");
        assert!(at.get(b"k1").is_some());
        idx.insert(&mut w, h(b"unrelated"), e("unrelated", "v"), &g);
        assert!(!idx.migrating(&g), "rebuilt, not stuck");
        // It does not end in a table that is no longer written to.
        assert!(at.entry().is_none(), "k1 is still in the table left");
        assert_eq!(idx.len(), len + 1);
        assert!(idx.get(hash, b"k1", &g).is_some());
        for (k, _) in &held {
            assert!(idx.get(other, k.as_bytes(), &g).is_some(), "{k} lost");
        }
        drop((k1, held));
        g.flush();
    }

    /// Every write finds a key that is still in the outgrown table: a
    /// replacement takes its slot there, a removal empties it, an eviction
    /// leaves its ghost there, and the compactor finds it by address. Once
    /// the resize is done, the counts match what the table holds.
    #[test]
    fn writes_reach_keys_not_moved_yet() {
        let idx = Index::new();
        let mut w = Writer::new();
        let g = epoch::pin();
        let mut i = 0;
        let mut keys = Vec::new();
        while idx.load_old(&g).is_none() {
            let k = format!("k{i}");
            insert(&idx, &mut w, &k, "v", &g);
            keys.push(k);
            i += 1;
        }
        let in_old = |k: &str| {
            let o = idx.load_old(&g).unwrap();
            o.find(h(k.as_bytes()), k.as_bytes()).is_some()
        };
        let old: Vec<String> = keys.iter().filter(|k| in_old(k)).take(4).cloned().collect();
        assert_eq!(old.len(), 4, "keys still in the old table");
        let len = idx.len();
        // Replace.
        let r = insert(&idx, &mut w, &old[0], "new", &g);
        retire(r.replaced().expect("replaced in place"), &g);
        assert_eq!(get(&idx, &old[0], &g).unwrap().value(), b"new");
        // Remove.
        retire(remove(&idx, &mut w, &old[1], &g).unwrap(), &g);
        assert!(get(&idx, &old[1], &g).is_none());
        // Find by address, then evict with a ghost.
        let e2 = Entry::clone(&get(&idx, &old[2], &g).unwrap());
        assert!(
            idx.find_ptr(&mut w, e2.hash(), e2.as_ptr() as usize, &g)
                .is_some()
        );
        let gone = idx
            .remove_if_same(&mut w, e2.hash(), &e2, Some(1), &g)
            .unwrap();
        retire(gone, &g);
        assert_eq!(idx.len(), len - 2);
        assert_eq!(idx.ghosts(), count_ghosts(&idx, &g));
        while idx.load_old(&g).is_some() {
            let k = format!("k{i}");
            insert(&idx, &mut w, &k, "v", &g);
            keys.push(k);
            i += 1;
        }
        assert_eq!(idx.ghosts(), count_ghosts(&idx, &g));
        for k in keys.iter().filter(|k| **k != old[1] && **k != old[2]) {
            assert!(get(&idx, k, &g).is_some(), "{k} lost");
        }
        drop(e2);
        g.flush();
    }

    #[test]
    fn tags_are_never_zero() {
        assert_eq!(tag_of(0), 1);
        assert_eq!(tag_of(0xFFFF_0000_FFFF_FFFF), 1);
        assert_eq!(tag_of(0x0000_BEEF_0000_0000), 0xBEEF);
        // A key whose hash has no tag bits works like any other.
        let idx = Index::new();
        let mut w = Writer::new();
        let g = epoch::pin();
        let hash = hash_in(3, 0);
        let a = at("a", hash);
        assert!(idx.insert(&mut w, hash, a.clone(), &g).is_new());
        assert!(idx.get(hash, b"a", &g).is_some());
        assert!(idx.get(hash, b"b", &g).is_none());
        assert!(idx.remove_if_same(&mut w, hash, &a, Some(1), &g).is_some());
        assert!(idx.get(hash, b"a", &g).is_none());
        assert!(matches!(
            idx.insert(&mut w, hash, a, &g),
            Inserted::New(Some(g)) if g == Ghost::new(1, 1)
        ));
    }

    /// An eviction leaves a ghost that lookups never see; the key's next
    /// insert consumes it and learns its note. A removal leaves nothing.
    #[test]
    fn an_eviction_leaves_a_ghost_for_the_next_insert() {
        let idx = Index::new();
        let mut w = Writer::new();
        let g = epoch::pin();
        for (k, note) in [("a", 0u8), ("b", 1), ("c", 2), ("d", 3)] {
            let hash = h(k.as_bytes());
            let a = e(k, "v");
            assert!(matches!(
                idx.insert(&mut w, hash, a.clone(), &g),
                Inserted::New(None)
            ));
            let stale = e(k, "v");
            assert!(
                idx.remove_if_same(&mut w, hash, &stale, Some(note), &g)
                    .is_none(),
                "another handle of the same key must not evict"
            );
            assert!(
                idx.remove_if_same(&mut w, hash, &a, Some(note), &g)
                    .is_some()
            );
            assert_eq!(idx.len(), 0);
            assert_eq!(idx.ghosts()[(note & 1) as usize], 1);
            assert_eq!(count_ghosts(&idx, &g), idx.ghosts());
            assert!(idx.get(hash, k.as_bytes(), &g).is_none());
            assert!(idx.remove(&mut w, hash, k.as_bytes(), &g).is_none());
            assert!(
                idx.remove_if_same(&mut w, hash, &a, Some(note), &g)
                    .is_none()
            );
            match idx.insert(&mut w, hash, a.clone(), &g) {
                Inserted::New(got) => assert_eq!(got, Some(Ghost::new(note, 1))),
                _ => panic!("the key was not present"),
            }
            assert_eq!(idx.ghosts(), [0, 0]);
            assert_eq!(idx.len(), 1);
            assert!(idx.get(hash, k.as_bytes(), &g).is_some());
            // Removed, not evicted: nothing to find next time.
            assert!(idx.remove(&mut w, hash, k.as_bytes(), &g).is_some());
            assert!(matches!(
                idx.insert(&mut w, hash, a, &g),
                Inserted::New(None)
            ));
            assert!(idx.remove(&mut w, hash, k.as_bytes(), &g).is_some());
        }
        assert_eq!(count_ghosts(&idx, &g), [0, 0]);
    }

    /// An insert into a bucket with no empty slot takes the oldest ghost
    /// there, and leaves the newer ones for their keys to find.
    #[test]
    fn inserts_reuse_the_oldest_ghost() {
        let idx = Index::new();
        let mut w = Writer::new();
        let g = epoch::pin();
        // Eight keys with one home bucket and a tag each fill that bucket.
        let keys: Vec<(String, u64)> = (1..=SLOTS as u16)
            .map(|t| (format!("k{t}"), hash_in(5, t)))
            .collect();
        let handles: Vec<Entry> = keys.iter().map(|(k, hash)| at(k, *hash)).collect();
        for ((_, hash), e) in keys.iter().zip(&handles) {
            assert!(idx.insert(&mut w, *hash, e.clone(), &g).is_new());
        }
        // Evict the first three, oldest first.
        for i in 0..3 {
            let evicted =
                idx.remove_if_same(&mut w, keys[i].1, &handles[i], Some((i == 1) as u8), &g);
            assert!(evicted.is_some());
        }
        assert_eq!(idx.ghosts(), [2, 1]);
        // A new key of that bucket takes the slot of the oldest ghost.
        let fresh = hash_in(5, 100);
        assert!(matches!(
            idx.insert(&mut w, fresh, at("fresh", fresh), &g),
            Inserted::New(None)
        ));
        assert_eq!(idx.ghosts(), [1, 1]);
        assert_eq!(count_ghosts(&idx, &g), [1, 1]);
        // The second key's ghost is still there; the first one's is gone,
        // and its insert takes the third's.
        // Two evictions ago: its own and the third key's.
        assert!(matches!(
            idx.insert(&mut w, keys[1].1, handles[1].clone(), &g),
            Inserted::New(Some(g)) if g == Ghost::new(1, 2)
        ));
        assert!(matches!(
            idx.insert(&mut w, keys[0].1, handles[0].clone(), &g),
            Inserted::New(None)
        ));
        assert_eq!(idx.ghosts(), [0, 0]);
        assert!(matches!(
            idx.insert(&mut w, keys[2].1, handles[2].clone(), &g),
            Inserted::New(None)
        ));
        assert_eq!(count_ghosts(&idx, &g), [0, 0]);
        for (k, hash) in &keys {
            assert!(idx.get(*hash, k.as_bytes(), &g).is_some(), "lost {k}");
        }
        assert!(idx.get(fresh, b"fresh", &g).is_some());
        assert_eq!(idx.len(), SLOTS + 1);
    }

    /// Ghosts do not survive a doubling, and the counts say so.
    #[test]
    fn growing_drops_ghosts() {
        let idx = Index::new();
        let mut w = Writer::new();
        let g = epoch::pin();
        let n = MIN_BUCKETS * SLOTS / 2;
        let handles: Vec<Entry> = (0..n).map(|i| e(&format!("g{i}"), "v")).collect();
        for e in &handles {
            idx.insert(&mut w, e.hash(), e.clone(), &g);
        }
        for (i, e) in handles.iter().enumerate().take(100) {
            assert!(
                idx.remove_if_same(&mut w, e.hash(), e, Some((i % 2 == 0) as u8), &g)
                    .is_some()
            );
        }
        assert_eq!(idx.ghosts(), [50, 50]);
        assert_eq!(count_ghosts(&idx, &g), [50, 50]);
        let buckets = idx.load(&g).buckets.len();
        let mut i = 0;
        while idx.load(&g).buckets.len() == buckets {
            let k = format!("more{i}");
            insert(&idx, &mut w, &k, "v", &g);
            i += 1;
        }
        // The resize moves the old table a few buckets per write; the
        // ghosts are dropped as their buckets are.
        while idx.load_old(&g).is_some() {
            let k = format!("more{i}");
            insert(&idx, &mut w, &k, "v", &g);
            i += 1;
        }
        assert_eq!(idx.ghosts(), [0, 0]);
        assert_eq!(count_ghosts(&idx, &g), [0, 0]);
        assert!(matches!(
            idx.insert(&mut w, handles[0].hash(), handles[0].clone(), &g),
            Inserted::New(None)
        ));
        for e in &handles[100..] {
            assert!(idx.get(e.hash(), e.key(), &g).is_some());
        }
    }

    /// Evictions and inserts at the load limit, where placements walk
    /// through buckets holding ghosts: no key is lost, no ghost is counted
    /// that is not there, and some of the keys that come back find theirs.
    #[test]
    fn eviction_churn_keeps_keys_and_ghost_counts() {
        let idx = Index::new();
        let mut w = Writer::new();
        let g = epoch::pin();
        let live = MIN_BUCKETS * SLOTS * MAX_LOAD_EIGHTHS / 8 - 8;
        let mut next = live;
        let mut keys: Vec<(usize, Entry)> = (0..live)
            .map(|id| (id, e(&format!("c{id}"), "v")))
            .collect();
        for (_, e) in &keys {
            assert!(idx.insert(&mut w, e.hash(), e.clone(), &g).is_new());
        }
        let mut gone: Vec<usize> = Vec::new();
        let (mut seed, mut back, mut remembered) = (12345u64, 0usize, 0usize);
        for round in 0..300_000 {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            let i = seed as usize % keys.len();
            let (id, old) = &keys[i];
            let note = (seed >> 40) as u8 & 3;
            assert!(
                idx.remove_if_same(&mut w, old.hash(), old, Some(note), &g)
                    .is_some(),
                "lost c{id}"
            );
            gone.push(*id);
            // Every third insert brings an evicted key back.
            let id = if round % 3 == 0 {
                back += 1;
                gone.swap_remove((seed >> 20) as usize % gone.len())
            } else {
                next += 1;
                next - 1
            };
            let fresh = e(&format!("c{id}"), "v");
            match idx.insert(&mut w, fresh.hash(), fresh.clone(), &g) {
                Inserted::New(ghost) => remembered += ghost.is_some() as usize,
                _ => panic!("c{id} was not present and the table is full"),
            }
            keys[i] = (id, fresh);
        }
        assert_eq!(idx.len(), keys.len());
        assert_eq!(idx.load(&g).buckets.len(), MIN_BUCKETS, "no growth");
        for (id, e) in &keys {
            assert!(idx.get(e.hash(), e.key(), &g).is_some(), "lost c{id}");
        }
        assert_eq!(count_ghosts(&idx, &g), idx.ghosts());
        // An eighth of the slots are free, so some returning keys find
        // their ghost still there and most do not.
        assert!(remembered > 0 && remembered < back, "{remembered}/{back}");
    }

    /// Readers run while the writer turns entries into ghosts and ghosts
    /// back into entries in the buckets they read: a present key is always
    /// found, and whatever a lookup returns is the key that was asked for.
    #[test]
    fn concurrent_readers_never_see_ghosts() {
        let idx = with_readers(
            |idx, i, g| {
                let k = format!("churn{i}");
                if let Some(got) = get(idx, &k, g) {
                    assert_eq!(got.key(), k.as_bytes());
                    assert_eq!(got.value(), b"x");
                }
            },
            |idx, w| {
                for round in 0..2000 {
                    let g = epoch::pin();
                    let handles: Vec<Entry> =
                        (0..200).map(|i| e(&format!("churn{i}"), "x")).collect();
                    for e in &handles {
                        match idx.insert(w, e.hash(), e.clone(), &g) {
                            Inserted::New(_) => {}
                            _ => panic!("every churn key was evicted last round"),
                        }
                    }
                    for (i, e) in handles.iter().enumerate() {
                        let note = ((i + round) % 4) as u8;
                        let old = idx
                            .remove_if_same(w, e.hash(), e, Some(note), &g)
                            .expect("present");
                        retire(old, &g);
                    }
                }
            },
        );
        let g = epoch::pin();
        assert_eq!(idx.len(), 200);
        assert_eq!(count_ghosts(&idx, &g), idx.ghosts());
    }
}
