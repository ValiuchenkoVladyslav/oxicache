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
//! cache hands over a hash whose every bit depends on the whole key (its
//! `spread`), so each field is even on its own, whatever the keys look like.
//!
//! Collisions never grow the table. It doubles only when it is full (7/8
//! of its slots); a key whose two buckets are full while the table is under
//! half that load displaces an occupant of its home bucket instead. Keys
//! crafted to share buckets therefore cost at most the two buckets they
//! land in, and the table stays bounded by the number of live entries.

#[cfg(loom)]
use loom::sync::atomic::{AtomicU64, AtomicUsize, fence};
use std::marker::PhantomData;
use std::mem::ManuallyDrop;
use std::ops::Deref;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering::*;
#[cfg(not(loom))]
use std::sync::atomic::{AtomicU64, AtomicUsize, fence};

use crossbeam_epoch::{self as epoch, Atomic, Guard, Owned};

use super::shard::Entry;

const SLOTS: usize = 8;
#[cfg(not(loom))]
const MIN_BUCKETS: usize = 64;
/// Few buckets, so a loom model fills them, and grows, in a few inserts.
#[cfg(loom)]
const MIN_BUCKETS: usize = 4;
/// Grow when the table is this full (in eighths).
const MAX_LOAD_EIGHTHS: usize = 7;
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

/// A `(bucket, slot)` position in a table.
type Slot = (usize, usize);

const _: () = assert!(
    std::mem::size_of::<usize>() == 8,
    "oxicache-server supports 64-bit targets only (48-bit pointer packing)"
);

#[repr(C, align(64))]
struct Bucket([AtomicU64; SLOTS]);

impl Bucket {
    /// Slot `i` without a bounds check. Every slot index in this module is
    /// either taken `% SLOTS`, found by `position` over the slots, or is the
    /// bit index of a mask with only the low `SLOTS` bits set.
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
#[cfg(not(loom))]
struct Buckets {
    ptr: std::ptr::NonNull<Bucket>,
    len: usize,
}

/// Under loom, an atomic is more than its bits and cannot live in zeroed
/// pages: the buckets are built one by one on the heap.
#[cfg(loom)]
struct Buckets(Box<[Bucket]>);

#[cfg(loom)]
impl Buckets {
    fn new(len: usize) -> Self {
        Self(
            (0..len)
                .map(|_| Bucket(std::array::from_fn(|_| AtomicU64::new(0))))
                .collect(),
        )
    }
}

#[cfg(loom)]
impl Deref for Buckets {
    type Target = [Bucket];
    fn deref(&self) -> &[Bucket] {
        &self.0
    }
}

#[cfg(not(loom))]
// SAFETY: the buckets are atomics; the mapping is owned by this value.
unsafe impl Send for Buckets {}
#[cfg(not(loom))]
unsafe impl Sync for Buckets {}

#[cfg(not(loom))]
impl Buckets {
    fn new(len: usize) -> Self {
        // Zero pages are empty buckets, and pages satisfy `Bucket`'s 64-byte
        // alignment.
        let ptr = super::slab::map_anon(len * std::mem::size_of::<Bucket>()).cast();
        Self { ptr, len }
    }
}

#[cfg(not(loom))]
impl std::ops::Deref for Buckets {
    type Target = [Bucket];
    #[inline(always)]
    fn deref(&self) -> &[Bucket] {
        // SAFETY: `len` buckets are mapped for the life of `self`.
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.len) }
    }
}

#[cfg(not(loom))]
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

    #[cfg(all(test, loom))]
    fn buckets_len(&self) -> usize {
        self.buckets.len()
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

    /// The two buckets `hash` may sit in: home, then alternate.
    #[inline]
    fn candidates(&self, hash: u64) -> [usize; 2] {
        let b1 = self.home(hash);
        [b1, self.alt(b1, tag_of(hash))]
    }

    /// Prefetch the header and first value lines of every entry whose tag
    /// matches `hash`. Addresses come from the slot words alone, so value
    /// lines need not wait for the header's `len`, and a batch's misses are
    /// all in flight at once.
    #[inline]
    fn prefetch_entries(&self, hash: u64) {
        let want = tag_bits(tag_of(hash));
        for b in self.candidates(hash) {
            for s in &self.bucket(b).0 {
                let w = s.load(Relaxed);
                if w & MATCH == want {
                    let p = (w & PTR_MASK) as *const u8;
                    for i in 0..3 {
                        // Hints past a short entry's end are harmless.
                        prefetch_addr(p.wrapping_add(i * 64));
                    }
                }
            }
        }
    }

    fn find(&self, hash: u64, key: &[u8]) -> Option<(usize, usize, u64)> {
        let want = tag_bits(tag_of(hash));
        for b in self.candidates(hash) {
            // Load the whole bucket and build a match mask without branching
            // per slot; only live entries with the right tag are touched.
            let bucket = self.bucket(b);
            let words: [u64; SLOTS] = std::array::from_fn(|i| bucket.slot(i).load(Acquire));
            let mut m = 0u32;
            for (i, &w) in words.iter().enumerate() {
                m |= ((w & MATCH == want) as u32) << i;
            }
            while m != 0 {
                let i = m.trailing_zeros() as usize;
                m &= m - 1;
                // SAFETY: only bits `0..SLOTS` of `m` are ever set, so `i < SLOTS`.
                let w = unsafe { *words.get_unchecked(i) };
                // SAFETY: a word that matched is a live entry under the guard.
                let e = unsafe { entry_at(w) };
                if e.key() == key {
                    return Some((b, i, w));
                }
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
    ManuallyDrop::new(unsafe { entry_from_word(w) })
}

/// # Safety
/// Takes ownership of the handle stored in `w`.
#[inline]
unsafe fn entry_from_word(w: u64) -> Entry {
    unsafe { Entry::from_raw((w & PTR_MASK) as *const std::ffi::c_void) }
}

/// What the index remembered of an evicted entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Ghost {
    /// The two bits the eviction recorded.
    pub note: u8,
    /// Evictions since that one, itself included: at least 1.
    pub age: u64,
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
pub struct Writer(());

impl Writer {
    pub(super) fn new() -> Self {
        Self(())
    }
}

/// What every lookup reads, on a line of its own: a writer's bookkeeping
/// stores must not invalidate the line readers need to find the table.
#[repr(align(128))]
struct ReadHot {
    table: Atomic<Table>,
    /// Seqlock over cuckoo displacement in the live table: odd while a path
    /// is being applied. A reader that misses re-checks it and retries, so
    /// an entry in flight between its two buckets is never reported absent.
    moving: AtomicU64,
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

impl Deref for EntryRef<'_> {
    type Target = Entry;
    #[inline]
    fn deref(&self) -> &Entry {
        &self.inner
    }
}

impl Index {
    pub fn new() -> Self {
        Self {
            r: ReadHot {
                table: Atomic::new(Table::new(MIN_BUCKETS)),
                moving: AtomicU64::new(0),
            },
            w: WriteHot {
                len: AtomicUsize::new(0),
                kick_seed: AtomicUsize::new(1),
                ghost_seq: AtomicU64::new(0),
                ghosts: [AtomicUsize::new(0), AtomicUsize::new(0)],
            },
        }
    }

    pub fn len(&self) -> usize {
        self.w.len.load(Relaxed)
    }

    #[inline]
    fn load<'g>(&self, guard: &'g Guard) -> &'g Table {
        // SAFETY: the table pointer is always valid and retired via the guard.
        unsafe { self.r.table.load(Acquire, guard).deref() }
    }

    /// Prefetch both candidate buckets for `hash`.
    #[inline]
    pub fn prefetch(&self, hash: u64, guard: &Guard) {
        let t = self.load(guard);
        for b in t.candidates(hash) {
            prefetch_line(t.bucket(b));
        }
    }

    /// Prefetch the candidate entries for `hash` (buckets must be hot).
    #[inline]
    pub fn prefetch_entries(&self, hash: u64, guard: &Guard) {
        self.load(guard).prefetch_entries(hash);
    }

    #[inline]
    pub fn get<'g>(&self, hash: u64, key: &[u8], guard: &'g Guard) -> Option<EntryRef<'g>> {
        loop {
            let seq = self.r.moving.load(Acquire);
            let t = self.load(guard);
            if let Some((_, _, w)) = t.find(hash, key) {
                // SAFETY: found under the guard; the entry outlives it.
                return Some(EntryRef {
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
            #[cfg(loom)]
            loom::thread::yield_now();
        }
    }

    /// Insert or replace `entry`. See [`Inserted`] for what can come back.
    pub fn insert(&self, _w: &mut Writer, hash: u64, entry: Entry, guard: &Guard) -> Inserted {
        let tag = tag_of(hash);
        let t = self.load(guard);
        if let Some((b, i, old)) = t.find(hash, entry.key()) {
            t.bucket(b)
                .slot(i)
                .store(word(tag, entry.into_raw()), Release);
            // SAFETY: the old handle is no longer reachable from the table.
            return Inserted::Replaced(unsafe { entry_from_word(old) });
        }
        let new_word = word(tag, entry.into_raw());
        let ghost = self.take_ghost(t, hash);
        if self.w.len.load(Relaxed) * 8 >= t.buckets.len() * SLOTS * MAX_LOAD_EIGHTHS {
            self.grow(guard);
        }
        loop {
            let t = self.load(guard);
            if self.place(t, hash, new_word, true) {
                self.w.len.fetch_add(1, Relaxed);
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
            self.grow(guard);
        }
    }

    /// Remove `key`, returning its handle.
    pub fn remove(&self, _w: &mut Writer, hash: u64, key: &[u8], guard: &Guard) -> Option<Entry> {
        let t = self.load(guard);
        let (b, i, w) = t.find(hash, key)?;
        Some(self.unlink(t, b, i, w, 0))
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
        let t = self.load(guard);
        let (b, i, w) = t.find(hash, entry.key())?;
        if (w & PTR_MASK) != entry.as_ptr() as u64 {
            return None;
        }
        let left = ghost.map_or(0, |note| {
            let seq = self.w.ghost_seq.load(Relaxed);
            self.w.ghost_seq.store(seq.wrapping_add(1), Relaxed);
            self.w.ghosts[(note & 1) as usize].fetch_add(1, Relaxed);
            ghost_word(tag_of(hash), seq, note)
        });
        Some(self.unlink(t, b, i, w, left))
    }

    /// Ghosts in the table, by the low bit of their note.
    pub fn ghosts(&self) -> [usize; 2] {
        self.w.ghosts.each_ref().map(|n| n.load(Relaxed))
    }

    /// Take the slot's entry out, leaving `left` there (0 or a ghost).
    #[inline]
    fn unlink(&self, t: &Table, b: usize, i: usize, w: u64, left: u64) -> Entry {
        t.bucket(b).slot(i).store(left, Release);
        self.w.len.fetch_sub(1, Relaxed);
        // SAFETY: unlinked; caller retires or keeps the handle.
        unsafe { entry_from_word(w) }
    }

    /// Consume the ghost with `hash`'s tag in its candidate buckets, if one
    /// is there. Only the tag is compared, so about one new key in ten
    /// thousand finds another key's ghost.
    fn take_ghost(&self, t: &Table, hash: u64) -> Option<Ghost> {
        let want = tag_bits(tag_of(hash)) | GHOST;
        for b in t.candidates(hash) {
            for s in &t.bucket(b).0 {
                let w = s.load(Relaxed);
                if w & MATCH == want {
                    s.store(0, Release);
                    self.forget(w);
                    let now = self.w.ghost_seq.load(Relaxed);
                    return Some(Ghost {
                        note: note_of(w),
                        age: age_of(w, now),
                    });
                }
            }
        }
        None
    }

    /// Count a ghost that is leaving the table.
    #[inline]
    fn forget(&self, ghost: u64) {
        self.w.ghosts[(note_of(ghost) & 1) as usize].fetch_sub(1, Relaxed);
    }

    /// A slot of `b` for a new word: an empty one, else the oldest ghost,
    /// which is forgotten. The caller stores into it.
    fn claim(&self, b: &Bucket) -> Option<usize> {
        let now = self.w.ghost_seq.load(Relaxed);
        let mut oldest: Option<(usize, u64)> = None;
        for (i, s) in b.0.iter().enumerate() {
            let w = s.load(Relaxed);
            if w == 0 {
                return Some(i);
            }
            if w & GHOST != 0 {
                let age = age_of(w, now);
                if oldest.is_none_or(|(_, a)| age > a) {
                    oldest = Some((i, age));
                }
            }
        }
        let (i, _) = oldest?;
        self.forget(b.slot(i).load(Relaxed));
        Some(i)
    }

    /// Cuckoo placement of a fresh word. In a `published` table, one readers
    /// can see, the moves are bracketed with the `moving` seqlock, so that a
    /// reader never misses a present key.
    fn place(&self, t: &Table, hash: u64, new_word: u64, published: bool) -> bool {
        let [b1, b2] = t.candidates(hash);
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
        if published {
            self.r.moving.fetch_add(1, Relaxed);
            fence(Release);
        }
        let (mut db, mut di) = dest;
        for &(sb, si) in path.iter().rev() {
            let w = t.bucket(sb).slot(si).load(Relaxed);
            t.bucket(db).slot(di).store(w, Release);
            (db, di) = (sb, si);
        }
        t.bucket(db).slot(di).store(new_word, Release);
        if published {
            self.r.moving.fetch_add(1, Release);
        }
        true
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

    fn grow(&self, guard: &Guard) {
        let old = self.r.table.load(Acquire, guard);
        // SAFETY: valid under the guard; single writer.
        let old_t = unsafe { old.deref() };
        let mut n = old_t.buckets.len() * 2;
        'retry: loop {
            let mut fresh = Table::new(n);
            for b in old_t.buckets.iter() {
                for s in &b.0 {
                    let w = s.load(Relaxed);
                    // Ghosts stay behind: where one belongs in the new
                    // table depends on hash bits its slot does not hold.
                    if is_live(w) {
                        // SAFETY: entry alive; we only read its hash.
                        let e = unsafe { entry_at(w) };
                        if !self.place(&fresh, e.hash(), w, false) {
                            // The handles placed so far still belong to
                            // `old`: dropping this table must not free them.
                            *fresh.owns.get_mut() = false;
                            n *= 2;
                            continue 'retry;
                        }
                    }
                }
            }
            let fresh = Owned::new(fresh).into_shared(guard);
            self.r.table.store(fresh, Release);
            self.w.ghosts[0].store(0, Relaxed);
            self.w.ghosts[1].store(0, Relaxed);
            // Readers may still borrow `old`, so disown it through the atomic
            // rather than a `&mut` that would alias them.
            old_t.owns.store(false, Relaxed);
            // SAFETY: unlinked above; its handles moved to `fresh`, so
            // dropping it later only frees the bucket array.
            unsafe {
                let retired: Owned<Table> = old.into_owned();
                guard.defer_unchecked(move || drop(retired));
            }
            return;
        }
    }
}

impl Drop for Index {
    fn drop(&mut self) {
        // SAFETY: no readers can exist while we hold `&mut self`.
        unsafe {
            let t = self.r.table.load(Relaxed, epoch::unprotected());
            if !t.is_null() {
                drop(t.into_owned());
            }
        }
    }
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
}

/// Retire an entry handle: it is dropped once every current reader unpins.
pub fn retire(entry: Entry, guard: &Guard) {
    // SAFETY: `Entry` is Send + 'static; dropping it later is always sound.
    unsafe { guard.defer_unchecked(move || drop(entry)) }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;

    fn h(k: &[u8]) -> u64 {
        use std::hash::{BuildHasher, Hasher};
        let mut s = rapidhash::fast::SeedableState::fixed().build_hasher();
        s.write(k);
        s.finish()
    }

    fn e(k: &str, v: &str) -> Entry {
        Entry::new(k.as_bytes(), v.as_bytes(), h(k.as_bytes()), 0)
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
            let got = idx.get(h(k.as_bytes()), k.as_bytes(), &g).expect("present");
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
            assert!(
                idx.remove(&mut w, h(k.as_bytes()), k.as_bytes(), &g)
                    .is_some()
            );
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
            assert!(idx.insert(&mut w, h(k.as_bytes()), e(&k, "v"), &g).is_new());
        }
        let mut seed = 12345u64;
        for _ in 0..1_000_000 {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            let i = seed as usize % keys.len();
            let k = format!("c{}", keys[i]);
            let old = idx.remove(&mut w, h(k.as_bytes()), k.as_bytes(), &g);
            assert!(old.is_some(), "lost {k}");
            keys[i] = next;
            next += 1;
            let k = format!("c{}", keys[i]);
            assert!(idx.insert(&mut w, h(k.as_bytes()), e(&k, "v"), &g).is_new());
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
                idx.insert(&mut w, h(k.as_bytes()), e(&k, "stable"), &g);
            }
        }
        let readers: Vec<_> = (0..if cfg!(miri) { 2 } else { 4 })
            .map(|_| {
                let (idx, stop) = (idx.clone(), stop.clone());
                std::thread::spawn(move || {
                    let mut n = 0u64;
                    while !stop.load(Relaxed) {
                        let g = epoch::pin();
                        for i in 0..200 {
                            let k = format!("stable{i}");
                            let got = idx.get(h(k.as_bytes()), k.as_bytes(), &g).expect("lost");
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
                // Under Miri, one round of 500: past the first growth (448
                // entries of 64 buckets) with the 200 stable keys.
                let (rounds, n) = if cfg!(miri) { (1, 500) } else { (20, 2000) };
                for round in 0..rounds {
                    let g = epoch::pin();
                    for i in 0..n {
                        let k = format!("churn{round}-{i}");
                        idx.insert(w, h(k.as_bytes()), e(&k, "x"), &g);
                    }
                    for i in 0..n {
                        let k = format!("churn{round}-{i}");
                        if let Some(old) = idx.remove(w, h(k.as_bytes()), k.as_bytes(), &g) {
                            retire(old, &g);
                        }
                    }
                }
            },
        );
    }

    /// Keys with one and the same 64-bit hash (what an attacker who knew the
    /// hash key would aim for) fill their two buckets and then displace one
    /// another; the table never grows for them.
    #[test]
    fn colliding_hashes_displace_instead_of_growing() {
        let idx = Index::new();
        let mut w = Writer::new();
        // A private collector: reclamation then depends on this test alone,
        // not on whatever other tests keep the global epoch pinned.
        let collector = epoch::Collector::new();
        let handle = collector.register();
        let g = handle.pin();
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
        for b in idx.load(g).buckets.iter() {
            for s in &b.0 {
                let w = s.load(Relaxed);
                if w & GHOST != 0 {
                    n[(note_of(w) & 1) as usize] += 1;
                }
            }
        }
        n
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
            Inserted::New(Some(Ghost { note: 1, age: 1 }))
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
                Inserted::New(got) => assert_eq!(got, Some(Ghost { note, age: 1 })),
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
            Inserted::New(Some(Ghost { note: 1, age: 2 }))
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
            idx.insert(&mut w, h(k.as_bytes()), e(&k, "v"), &g);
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
                if let Some(got) = idx.get(h(k.as_bytes()), k.as_bytes(), g) {
                    assert_eq!(got.key(), k.as_bytes());
                    assert_eq!(got.value(), b"x");
                }
            },
            |idx, w| {
                for round in 0..if cfg!(miri) { 2 } else { 2000 } {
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

/// Loom models of the lock-free read side: every interleaving (up to the
/// preemption bound) of a reader with the writer's displacement, growth,
/// replacement and removal. Run with
/// `RUSTFLAGS="--cfg loom --cfg crossbeam_loom" cargo test -p oxicache-core
/// --release --lib loom`.
#[cfg(all(test, loom))]
mod loom_tests {
    use super::*;
    use loom::sync::Arc;

    /// A hash with home bucket `home` (of [`MIN_BUCKETS`]) and tag `tag`.
    fn hash(home: usize, tag: u16) -> u64 {
        (u64::from(tag) << 32) | home as u64
    }

    fn entry(name: &str, value: &str, home: usize, tag: u16) -> (u64, Entry) {
        let h = hash(home, tag);
        (h, Entry::new(name.as_bytes(), value.as_bytes(), h, 0))
    }

    /// The tags `0x100 + i` whose alternate bucket from `home` is `alt`.
    fn tags_with_alt(t: &Table, home: usize, alt: usize) -> impl Iterator<Item = u16> + '_ {
        (0x100u16..).filter(move |&tag| t.alt(home, tag) == alt)
    }

    fn model(f: impl Fn() + Sync + Send + 'static) {
        let mut b = loom::model::Builder::new();
        b.preemption_bound.get_or_insert(3);
        // The single-threaded setup alone makes more atomic accesses than
        // the default 1000 branches allow.
        b.max_branches = 100_000;
        b.check(f);
    }

    /// A key in flight from its alternate bucket back to its home bucket,
    /// while a reader looks it up home-first: the reader can see it in
    /// neither, and only the `moving` seqlock tells it to look again.
    #[test]
    fn a_displaced_key_is_never_missed() {
        model(|| {
            let idx = Arc::new(Index::new());
            let mut w = Writer::new();
            let g = epoch::pin();
            let t = idx.load(&g);
            // K's buckets are 0 and 1. Bucket 1 is filled with keys whose
            // home is 2 and alternate 1, put there because 2 was full;
            // then 2 is emptied, so the walk moves one of them home.
            let tk = tags_with_alt(t, 0, 1).next().unwrap();
            let fill: Vec<_> = tags_with_alt(t, 2, 3)
                .take(SLOTS)
                .enumerate()
                .map(|(i, tag)| entry(&format!("f{i}"), "f", 2, tag))
                .collect();
            for (h, e) in &fill {
                assert!(idx.insert(&mut w, *h, e.clone(), &g).is_new());
            }
            let tw: Vec<u16> = tags_with_alt(t, 2, 1).take(SLOTS).collect();
            for (i, &tag) in tw.iter().enumerate() {
                let (h, e) = entry(&format!("w{i}"), "w", 2, tag);
                assert!(idx.insert(&mut w, h, e, &g).is_new());
            }
            for (h, e) in &fill {
                drop(idx.remove(&mut w, *h, e.key(), &g).unwrap());
            }
            for (i, tag) in tags_with_alt(t, 0, 1).take(SLOTS).enumerate() {
                let (h, e) = entry(&format!("v{i}"), "v", 0, tag);
                assert!(idx.insert(&mut w, h, e, &g).is_new());
            }
            // The walk starts from bucket 1 (the seed is odd) at a slot the
            // seed's next value picks: that slot's key is the one moved.
            assert_eq!(idx.w.kick_seed.load(Relaxed) & 1, 1);
            let moved = (next_seed(idx.w.kick_seed.load(Relaxed)) >> 33) % SLOTS;
            drop(g);

            let reader = {
                let idx = idx.clone();
                let tag = tw[moved];
                loom::thread::spawn(move || {
                    let g = epoch::pin();
                    let key = format!("w{moved}");
                    let e = idx.get(hash(2, tag), key.as_bytes(), &g);
                    assert_eq!(e.expect("never invisible").value(), b"w");
                })
            };
            let g = epoch::pin();
            let (h, k) = entry("k", "k", 0, tk);
            assert!(idx.insert(&mut w, h, k, &g).is_new());
            drop(g);
            reader.join().unwrap();
            // The model did exercise the move back home.
            let g = epoch::pin();
            let t = idx.load(&g);
            assert!(t.bucket(2).0.iter().any(|s| s.load(Relaxed) != 0));
        });
    }

    /// A reader racing a resize finds its key in the old table or the new
    /// one, and the old table outlives the reader's pin.
    #[test]
    fn a_reader_survives_growth() {
        model(|| {
            let idx = Arc::new(Index::new());
            let mut w = Writer::new();
            let g = epoch::pin();
            let cap = MIN_BUCKETS * SLOTS * MAX_LOAD_EIGHTHS / 8;
            let keys: Vec<(u64, Entry)> = (0..cap)
                .map(|i| entry(&format!("g{i}"), "g", i % MIN_BUCKETS, 0x100 + i as u16))
                .collect();
            for (h, e) in &keys {
                assert!(idx.insert(&mut w, *h, e.clone(), &g).is_new());
            }
            drop(g);
            let (h0, e0) = (keys[0].0, keys[0].1.clone());
            drop(keys);
            let reader = {
                let idx = idx.clone();
                loom::thread::spawn(move || {
                    let g = epoch::pin();
                    let e = idx.get(h0, e0.key(), &g).expect("present throughout");
                    assert_eq!(e.value(), b"g");
                })
            };
            let g = epoch::pin();
            let before = Table::buckets_len(idx.load(&g));
            let (h, e) = entry("last", "g", 1, 0x7777);
            assert!(idx.insert(&mut w, h, e, &g).is_new());
            assert!(Table::buckets_len(idx.load(&g)) > before, "grew");
            drop(g);
            reader.join().unwrap();
        });
    }

    /// A reader racing a replacement and then a removal sees the old value,
    /// the new one or nothing, and a handle it cloned stays valid after the
    /// writer retired the entry.
    #[test]
    fn replace_and_remove_retire_safely() {
        model(|| {
            let idx = Arc::new(Index::new());
            let mut w = Writer::new();
            let (h, a) = entry("k", "a", 1, 0x123);
            {
                let g = epoch::pin();
                assert!(idx.insert(&mut w, h, a, &g).is_new());
            }
            let reader = {
                let idx = idx.clone();
                loom::thread::spawn(move || {
                    let held = {
                        let g = epoch::pin();
                        idx.get(h, b"k", &g).map(|e| Entry::clone(&e))
                    };
                    if let Some(e) = held {
                        assert!(e.value() == b"a" || e.value() == b"b");
                    }
                })
            };
            {
                let g = epoch::pin();
                let (_, b) = entry("k", "b", 1, 0x123);
                let old = idx.insert(&mut w, h, b, &g).replaced().unwrap();
                retire(old, &g);
                retire(idx.remove(&mut w, h, b"k", &g).unwrap(), &g);
            }
            reader.join().unwrap();
        });
    }
}
