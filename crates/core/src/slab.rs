//! Process-wide slab for entry allocations.
//!
//! Entries are allocated on one worker thread and freed by the thread that
//! retired them (the writer that replaced, deleted or evicted them, not
//! always the one that allocated them; an exited thread's leftovers go to
//! whichever thread flushes next), so the slab is global. A chunk is as
//! long as its entry, rounded up to [`STEP`] (16 bytes, as memcached's
//! chunks are rounded to 8; 32 at least), and its *class* is that
//! length: there is a list of free chunks per class under a short mutex,
//! fronted for the classes up to [`MAGAZINE_MAX`] by unsynchronised
//! per-thread magazines.
//!
//! # One pool for every class
//!
//! No class owns memory. When a class's list is empty a chunk is carved
//! from one pool of free *extents* (byte ranges), the smallest that fits
//! first, and free extents that touch merge. So a class that holds three
//! entries holds three chunks, not a span of its own, and what the slab
//! holds beyond its entries does not grow with the number of sizes in use.
//!
//! Where a freed chunk goes depends on its size:
//!
//! - Above [`MAGAZINE_MAX`] it waits in its class's list for an entry of
//!   exactly its size, which a cache of one value size always has; as soon
//!   as the pool cannot serve some chunk, all those lists are emptied into
//!   the pool ([`Pages::consolidate`]). A chunk carved for such a class
//!   takes a whole extent that is up to 1/[`ABSORB`] longer than it needs:
//!   the few bytes over, left free between two chunks, would serve nothing.
//! - Up to [`MAGAZINE_MAX`], chunks are carved several at a time and only
//!   their own class takes them again. When the mix of sizes moves, or
//!   just drifts, those lists grow, and [`maintain`] turns them back into
//!   pool by *evacuating* spans; at once ([`trim`]) when the arena has to
//!   grow while they are long.
//!
//! # Spans
//!
//! The arena is cut into spans of [`SPAN`] bytes, and a chunk belongs to
//! the span it starts in. An evacuating span's free chunks leave the lists
//! (they are *parked*), nothing is carved in it, and the cache moves the
//! entries still in it into other chunks ([`with_evacuating`], and the
//! shard's `relocate`). Once every chunk of the span is back, they all
//! return to the pool as extents. If a few do not come back, because
//! someone holds their entries, the others return to it all the same
//! ([`give_up`]). [`maintain`] evacuates the spans with the
//! most free chunk bytes for the bytes still live in them, and, when the
//! pool holds much more than chunks are taking from it, the spans of the
//! emptiest units (below), so that those can go back to the kernel. It does
//! so a few at a time ([`MOVING_SHARE`]), and [`settle`] goes on with the
//! next as soon as those are empty: the entries move into the holes of spans
//! whose turn has not come, and take no new memory.
//!
//! Which chunks a span holds is read from a bitmap of chunk starts (a bit
//! per [`STEP`]) and from the chunks themselves: the `u16` at [`CLASS_AT`]
//! of a carved chunk holds its class, and the `u32` at [`RC_AT`] is zero
//! while no entry lives in it (the entry's reference count is there).
//!
//! # Memory
//!
//! The arena is one reserved stretch of address space, made usable 8 MiB at
//! a time. It becomes resident, and goes back to the kernel, a *unit* at a
//! time ([`unit`]), lowest addresses first: a 2 MiB huge page (the arena is
//! advised `MADV_HUGEPAGE`; glibc's heap left the dTLB missing about twice
//! per looked-up key), which is never split, or, for a small cache, a span
//! ([`use_small_units`]). No chunk crosses a unit's end. Spans become resident
//! on small pages; where a huge page's worth of them is, the kernel is asked to
//! make it one ([`join`]), until one of them goes back.
//!
//! Emptying a unit takes moving what lives in it. When the process is over
//! what it may hold and cannot wait for that (the cache tells the slab its
//! limit, [`set_limit`]), the whole pages inside free extents go back to
//! the kernel at once ([`relieve`]); that splits huge pages, so it is only
//! done past the limit and a margin.
//!
//! Sizes above [`MAX_SLAB`] are not served; those go to [`large`](super::large).

#[cfg(unix)]
pub(crate) mod sweep;

use std::cell::UnsafeCell;
use std::collections::{BTreeMap, BTreeSet};
use std::ptr::NonNull;
use std::sync::atomic::{
    AtomicBool, AtomicU16, AtomicU32, AtomicU64, AtomicUsize, Ordering::Relaxed,
};

use parking_lot::{Mutex, MutexGuard};

use super::mem::{self, Apart};

/// Largest chunk the slab serves.
pub const MAX_SLAB: usize = 64 << 10;
/// Granularity and alignment of chunks. 16 rather than 32: half the
/// padding again: 10 % more entries of 50-byte values in the same memory,
/// and 2-3 % fewer misses on Twitter's cluster 44, at a cost measured
/// within noise: an entry's 32-byte header now crosses a cache line in one
/// chunk of four that start mid-line, and the key compare and the hit flag
/// may then take two lines (docs/performance.md, round 39).
pub const STEP: usize = 16;
/// A class per chunk size: a chunk is as long as what it holds, rounded up
/// to [`STEP`] (and at times a little longer, see [`ABSORB`]).
pub const CLASSES: usize = MAX_SLAB / STEP;
const _: () = assert!(CLASSES < u16::MAX as usize, "u16::MAX is reserved");
/// Longest chunk whose lines are all fetched ahead of its use
/// ([`Magazine::warm_next`]).
const WARM_MAX: usize = 1 << 10;
/// A magazine refill moves about this many bytes of chunks, and a magazine
/// holds up to twice that. Small: what the magazines hold is memory no
/// entry uses, per class and per thread.
const BATCH_BYTES: usize = 2 << 10;
/// Classes above this size have no magazine: a chunk goes straight to and
/// from its class's list, whose lock is little next to copying the value.
/// Below it, chunks are carved several at a time and only their own class
/// uses them again until their span is evacuated; above it, a free chunk
/// goes back to the pool as soon as something does not fit there.
const MAGAZINE_MAX: usize = 2 << 10;
const MAGAZINES: usize = MAGAZINE_MAX / STEP;
/// A chunk above [`MAGAZINE_MAX`] takes a whole free extent that is up to
/// 1/16 longer than it needs, rather than leave the difference free
/// between two chunks, where little could use it.
const ABSORB: usize = 16;

/// The unit of evacuation. A chunk belongs to the span it starts in, and
/// may end in the next.
const SPAN_SHIFT: u32 = 18;
pub(crate) const SPAN: usize = 1 << SPAN_SHIFT;
const HUGE: usize = 2 << 20;
/// The arena is made usable this much at a time.
const REGION: usize = 8 << 20;
const _: () = assert!(REGION.is_multiple_of(HUGE) && HUGE.is_multiple_of(SPAN));
const _: () = assert!(MAX_SLAB <= SPAN);
// A region's bitmaps are whole pages, of up to 64 KiB.
const _: () = assert!((REGION / SPAN * WORDS * 8).is_multiple_of(64 << 10));
/// Words of a span's bitmap of chunk starts.
const WORDS: usize = SPAN / STEP / 64;

/// What every allocation and every free reads and next to nothing changes:
/// on lines of its own, or a counter beside it, changed by every flush,
/// would take it out of the other CPUs' caches each time.
struct Settled {
    /// What the arena takes from the kernel and gives back to it at a time:
    /// a huge page, or a span in a process that asked for small units.
    unit: AtomicUsize,
    /// The reserved address space's start, its [`Span`]s and their bitmaps
    /// of chunk starts. Set once, under [`PAGES`], before any chunk is
    /// handed out.
    base: AtomicUsize,
    spans: AtomicUsize,
    starts: AtomicUsize,
    /// Spans evacuating now; the fast paths look for evacuating spans only
    /// while this is not zero.
    evacuating: AtomicUsize,
    /// Times evacuations were begun: a thread that finds it changed gives
    /// its cached chunks back ([`yield_thread_cache`]).
    begun: AtomicUsize,
    /// What a thread may keep of the chunks above [`MAGAZINE_MAX`]
    /// ([`Kept`]), in bytes ([`keep_for`]). 128 KiB is what a writer retires
    /// of large values between two flushes (`FLUSH_BYTES` in the crate
    /// root), and so about what one flush frees at a time.
    keep: AtomicUsize,
    /// What the slab's resident memory and the large entries' may come to
    /// together, and by how much they may pass it before free extents' pages
    /// are given back ([`relieve`]). Set by the cache.
    limit: AtomicUsize,
    slack: AtomicUsize,
}

static SLAB: Apart<Settled> = Apart(Settled {
    unit: AtomicUsize::new(HUGE),
    base: AtomicUsize::new(0),
    spans: AtomicUsize::new(0),
    starts: AtomicUsize::new(0),
    evacuating: AtomicUsize::new(0),
    begun: AtomicUsize::new(0),
    keep: AtomicUsize::new(KEEP_MAX),
    limit: AtomicUsize::new(usize::MAX),
    slack: AtomicUsize::new(0),
});

/// The unit of memory the arena makes resident and gives back.
#[inline]
pub(crate) fn unit() -> usize {
    SLAB.unit.load(Relaxed)
}

/// Have the arena take and give back memory a span at a time, on small
/// pages at first ([`join`]), rather than a huge page at a time. For a small
/// cache: with huge pages as the unit up to one of them is free at any time,
/// and making room in the arena means emptying one, which is a large share
/// of a cache of a few dozen MiB. Only before the arena's first use; later
/// it does nothing.
pub(crate) fn use_small_units() {
    let pages = PAGES.lock();
    if pages.next == 0 {
        SLAB.unit.store(SPAN, Relaxed);
    }
}

/// Where in a carved chunk the slab keeps its class, a `u16`: the user of
/// the chunk may store there, atomically, only the class [`alloc`] gave.
pub(crate) const CLASS_AT: usize = 22;
/// Where in a chunk a nonzero `u32` says that an entry may live in it. The
/// slab zeroes it when it carves the chunk; the user must leave it zero
/// when it frees the chunk, and write it atomically.
pub(crate) const RC_AT: usize = 0;

/// The class serving `size` bytes, or `None` above [`MAX_SLAB`].
#[inline]
pub fn class_of(size: usize) -> Option<usize> {
    debug_assert!(size > 0);
    // A chunk holds the class and the count the slab reads (`CLASS_AT`,
    // `RC_AT`) whatever its use, so none is shorter than `MIN_CHUNK`.
    // As `div_ceil(STEP) - 1` would, for a size over 0.
    (size <= MAX_SLAB).then(|| (size.max(MIN_CHUNK) - 1) / STEP)
}

/// The shortest chunk: room for the class at [`CLASS_AT`].
pub(super) const MIN_CHUNK: usize = 32;
const _: () = assert!(CLASS_AT + 2 <= MIN_CHUNK);

/// Chunk size of `class`.
#[inline]
pub const fn class_size(class: usize) -> usize {
    (class + 1) * STEP
}

/// How much longer than `size` a chunk for it may be.
#[inline]
fn slack(size: usize) -> usize {
    if size > MAGAZINE_MAX {
        size / ABSORB
    } else {
        0
    }
}

/// Chunks a magazine moves per refill, 0 for a class without one.
#[inline]
fn batch(class: usize) -> usize {
    if class >= MAGAZINES {
        0
    } else {
        (BATCH_BYTES / class_size(class)).clamp(2, 16)
    }
}

/// What the slab knows of one span.
struct Span {
    /// Whether the span is evacuating: its chunks are handed out no more.
    /// Set and cleared by [`maintain`]; read everywhere as a hint, and
    /// under a class's lock or [`PAGES`] where it decides.
    evac: AtomicBool,
    /// At the first span of a unit: whether the unit is being
    /// emptied to go back to the kernel; nothing is carved in it then.
    /// Changed under [`PAGES`].
    drain: AtomicBool,
    /// Bytes of the chunks that start here; changed under [`PAGES`].
    carved: AtomicU32,
    /// Of those, the bytes in class lists, parked ones included.
    free: AtomicU32,
    /// The [`maintain`] tick until which its unit is not emptied: the span
    /// could not be ([`give_up`]).
    rests: AtomicU32,
}

#[inline]
fn span_of(p: usize) -> usize {
    (p - SLAB.base.load(Relaxed)) >> SPAN_SHIFT
}

#[inline]
fn span_base(s: usize) -> usize {
    SLAB.base.load(Relaxed) + (s << SPAN_SHIFT)
}

#[inline]
fn span(s: usize) -> &'static Span {
    let m = SLAB.spans.load(Relaxed) as *const Span;
    debug_assert!(!m.is_null());
    // SAFETY: `s` lies in the reservation, whose metadata array (zeroed
    // memory, a valid `Span` each) lives for the rest of the process.
    unsafe { &*m.add(s) }
}

#[inline]
fn starts(s: usize) -> &'static [AtomicU64; WORDS] {
    let m = SLAB.starts.load(Relaxed) as *const [AtomicU64; WORDS];
    // SAFETY: as for `span`.
    unsafe { &*m.add(s) }
}

/// The start of the unit holding `p`.
#[inline]
fn unit_start(p: usize) -> usize {
    let base = SLAB.base.load(Relaxed);
    base + ((p - base) & !(unit() - 1))
}

/// The span whose `drain` flag stands for the unit holding `p`.
#[inline]
fn unit_head(p: usize) -> &'static Span {
    span(span_of(unit_start(p)))
}

/// Whether chunk `p` is in a span being evacuated. Only a hint outside the
/// class's lock.
#[inline]
fn in_evacuating(p: usize) -> bool {
    span(span_of(p)).evac.load(Relaxed)
}

/// The class a carved chunk was given.
#[inline]
fn class_at(p: usize) -> usize {
    // SAFETY: `p` starts a carved chunk, whose class is only ever written
    // atomically.
    unsafe { (*((p + CLASS_AT) as *const AtomicU16)).load(Relaxed) as usize }
}

/// Whether an entry may live in the chunk at `p`.
#[inline]
fn in_use(p: usize) -> bool {
    // SAFETY: as for `class_at`.
    unsafe { (*((p + RC_AT) as *const AtomicU32)).load(Relaxed) != 0 }
}

/// The positions of the bits set in `x`, lowest first.
#[inline(always)]
fn bits(mut x: u64) -> impl Iterator<Item = usize> {
    std::iter::from_fn(move || {
        if x == 0 {
            return None;
        }
        let i = x.trailing_zeros() as usize;
        x &= x - 1;
        Some(i)
    })
}

/// Call `f` with each chunk that starts in span `s`, lowest first.
#[inline]
fn each_chunk_in(s: usize, mut f: impl FnMut(usize)) {
    let base = span_base(s);
    for (w, word) in starts(s).iter().enumerate() {
        for i in bits(word.load(Relaxed)) {
            f(base + (w * 64 + i) * STEP);
        }
    }
}

/// The classes of the chunks that start in `spans`, each once, shortest first.
fn classes_in(spans: impl IntoIterator<Item = usize>) -> impl Iterator<Item = usize> {
    let mut classes = [0_u64; CLASSES / 64];
    for s in spans {
        each_chunk_in(s, |p| {
            let class = class_at(p);
            classes[class / 64] |= 1 << (class % 64);
        });
    }
    let each = |(w, word)| bits(word).map(move |i| w * 64 + i);
    classes.into_iter().enumerate().flat_map(each)
}

/// The memory of the chunks that start in span `s`, as the start and length
/// of each stretch without a gap.
fn runs_in(s: usize) -> Vec<(usize, usize)> {
    let mut runs: Vec<(usize, usize)> = Vec::new();
    each_chunk_in(s, |p| {
        let size = class_size(class_at(p));
        match runs.last_mut() {
            Some((a, len)) if *a + *len == p => *len += size,
            _ => runs.push((p, size)),
        }
    });
    runs
}

/// The pool: free extents of the units that are resident, and the
/// units that are not.
struct Pages {
    /// Every free extent, by end (its first byte past it), with its
    /// length. None crosses a unit's end, and no two touch within one.
    /// By end, so that carving a chunk off the front of an extent, the
    /// most common change, leaves its key as it is.
    by_addr: BTreeMap<usize, usize>,
    /// Those a chunk may be carved from, by length then start: the ones
    /// that start outside evacuating spans and draining units.
    by_len: Lengths,
    /// Units made usable and not resident, by address.
    cold: BTreeSet<usize>,
    /// Bytes of the reservation made usable so far, and its length.
    next: usize,
    len: usize,
    /// Draining units, each with the tick it started at.
    draining: Vec<(usize, u64)>,
    /// The extents whose whole pages went back to the kernel while they
    /// wait in the pool ([`Pages::shed`]), by start, with those bytes.
    shed: BTreeMap<usize, usize>,
    /// In a process with small units, the huge pages' worth of units,
    /// by address, that are on a huge page all the same ([`join`]). None of
    /// their pages has been given back.
    joined: BTreeSet<usize>,
    /// Which huge page's worth to look at next for that, counted from the
    /// start of the arena: past the last tried, so that one the kernel
    /// refuses (it holds a value on its way to a socket) does not keep the
    /// others waiting.
    #[cfg(all(target_os = "linux", not(miri)))]
    join_next: usize,
    /// One of the [`joined`](Self::joined) was split since [`maintain`] last
    /// looked.
    parted: bool,
    /// The background thread, which [`Pages::ask_to_trim`] wakes.
    keeper: Option<std::thread::Thread>,
    /// An empty buffer that [`Pages::consolidate`] swaps for a class's
    /// list, so that it keeps some capacity.
    scratch: Vec<usize>,
}

static PAGES: Mutex<Pages> = Mutex::new(Pages::new());

/// Free extents by length, then start, each packed into one `u64`: the
/// length in [`STEP`]s above [`LEN_SHIFT`] bits, the start's offset in the
/// reservation in [`STEP`]s below. Half the bytes of a `(usize, usize)`
/// key and one comparison each, for the same order.
struct Lengths(BTreeSet<u64>);

/// Bits of a [`Lengths`] key that hold the start: enough for the largest
/// reservation, in [`STEP`]s.
const LEN_SHIFT: u32 = 40 - STEP.trailing_zeros();
const _: () = assert!(HUGE / STEP < 1 << (64 - LEN_SHIFT));

impl Lengths {
    #[inline]
    fn key(len: usize, a: usize) -> u64 {
        let at = (a - SLAB.base.load(Relaxed)) / STEP;
        debug_assert!(at < 1 << LEN_SHIFT && len / STEP < 1 << (64 - LEN_SHIFT));
        ((len / STEP) as u64) << LEN_SHIFT | at as u64
    }

    #[inline]
    fn unkey(k: u64) -> (usize, usize) {
        let len = (k >> LEN_SHIFT) as usize * STEP;
        let at = (k & ((1 << LEN_SHIFT) - 1)) as usize * STEP;
        (len, SLAB.base.load(Relaxed) + at)
    }

    #[inline]
    fn insert(&mut self, len: usize, a: usize) {
        self.0.insert(Self::key(len, a));
    }

    #[inline]
    fn remove(&mut self, len: usize, a: usize) {
        self.0.remove(&Self::key(len, a));
    }

    /// The shortest extent of at least `len` bytes, the lowest among
    /// equals, as its length and start.
    #[inline]
    fn first_from(&self, len: usize) -> Option<(usize, usize)> {
        let k = ((len / STEP) as u64) << LEN_SHIFT;
        self.0.range(k..).next().map(|&k| Self::unkey(k))
    }

    /// The extents of at least `len` bytes, shortest first.
    fn from(&self, len: usize) -> impl Iterator<Item = (usize, usize)> + '_ {
        let k = ((len / STEP) as u64) << LEN_SHIFT;
        self.0.range(k..).map(|&k| Self::unkey(k))
    }

    /// Every extent, longest first, and the highest among equals.
    fn iter_rev(&self) -> impl Iterator<Item = (usize, usize)> + '_ {
        self.0.iter().rev().map(|&k| Self::unkey(k))
    }

    #[cfg(test)]
    fn contains(&self, len: usize, a: usize) -> bool {
        self.0.contains(&Self::key(len, a))
    }
}

/// What changes with [`PAGES`] held, as chunks are carved and merged.
struct Counts {
    /// Bytes of resident units, of free extents in them and of carved
    /// chunks.
    mapped: AtomicUsize,
    pool: AtomicUsize,
    carved: AtomicUsize,
    /// Bytes of the pool that are not resident: pages of free extents given
    /// back to the kernel under pressure ([`Pages::shed`]).
    shed: AtomicUsize,
    /// The most the pool held when it could not serve a chunk and another
    /// unit was made resident, since it was last asked ([`unfit`]); 0 if
    /// none was.
    unfit: AtomicUsize,
}

static COUNTS: Apart<Counts> = Apart(Counts {
    mapped: AtomicUsize::new(0),
    pool: AtomicUsize::new(0),
    carved: AtomicUsize::new(0),
    shed: AtomicUsize::new(0),
    unfit: AtomicUsize::new(0),
});

/// Bytes of the chunks in the lists of the classes with a magazine that are
/// not parked. Threads whose classes, and so whose locks, differ all change
/// this one, so it is changed once for all the chunks a lock is taken for.
static FREE: Apart<AtomicUsize> = Apart(AtomicUsize::new(0));
/// And of those of the classes without, which go back to the pool when it
/// cannot serve a chunk ([`Pages::consolidate`]).
static FREE_LARGE: Apart<AtomicUsize> = Apart(AtomicUsize::new(0));
/// Pages of a free extent worth a call to give back, at least.
const SHED_PAGES: usize = 2;

/// What the slab's resident memory and the large entries' may come to
/// together before those who take more have to make room for it, and whether
/// they passed it ([`pressed`]). Unlike [the limit](Settled), which the slab
/// keeps to with what it has free, this takes the cache's help: it is set only
/// where somebody does what that asks for
/// ([`Cache::make_room`](crate::Cache::make_room)).
static CEILING: AtomicUsize = AtomicUsize::new(usize::MAX);

/// Every write reads it, and it seldom changes.
static PRESSED: Apart<AtomicBool> = Apart(AtomicBool::new(false));

/// The slab's resident memory and the large entries', with what either keeps
/// free.
#[inline]
pub(crate) fn held() -> usize {
    (COUNTS.mapped.load(Relaxed) + super::large::in_use() + super::large::warm())
        .saturating_sub(COUNTS.shed.load(Relaxed))
}

/// What [`held`] may come to; `usize::MAX` if nobody has set it.
pub(crate) fn ceiling() -> usize {
    CEILING.load(Relaxed)
}

/// Set the ceiling on [`held`] and look whether it is passed.
pub(crate) fn set_ceiling(bytes: usize) {
    CEILING.store(bytes, Relaxed);
    if bytes == usize::MAX {
        PRESSED.store(false, Relaxed);
    }
    grew();
}

/// `bytes` more are resident that [`held`] does not count: until the next
/// [`set_ceiling`], there is less room for what it does.
pub(crate) fn grew_outside(bytes: usize) {
    let ceiling = CEILING.load(Relaxed);
    if ceiling != usize::MAX {
        CEILING.store(ceiling.saturating_sub(bytes), Relaxed);
        grew();
    }
}

/// Called where [`held`] has grown.
#[inline]
pub(crate) fn grew() {
    if held() > CEILING.load(Relaxed) {
        PRESSED.store(true, Relaxed);
    }
}

/// Whether the ceiling was passed and room has not been made since.
#[inline(always)]
pub(crate) fn pressed() -> bool {
    PRESSED.load(Relaxed)
}

/// Room has been made.
pub(crate) fn eased() {
    PRESSED.store(false, Relaxed);
}

/// Tell the slab what its resident memory and the large entries' may come
/// to together, and by how much they may pass it.
pub(crate) fn set_limit(limit: usize, slack: usize) {
    SLAB.limit.store(limit, Relaxed);
    SLAB.slack.store(slack, Relaxed);
}

/// If the slab's resident memory and the large entries' are over their
/// limit by more than its slack, give pages of free extents back to the
/// kernel until they are not. Called where memory has just been taken.
#[inline]
pub(crate) fn relieve() {
    if let Some(over) = over_limit() {
        relieve_now(over);
    }
}

/// How far the slab's resident memory and the large entries' are over
/// their limit, if by more than its slack.
#[inline]
fn over_limit() -> Option<usize> {
    let (limit, held) = (SLAB.limit.load(Relaxed), held());
    (held > limit.saturating_add(SLAB.slack.load(Relaxed))).then(|| held - limit)
}

#[cold]
fn relieve_now(over: usize) {
    let mut pages = PAGES.lock();
    #[cfg(all(target_os = "linux", not(miri)))]
    pages.shed(over, false);
    #[cfg(not(all(target_os = "linux", not(miri))))]
    let _ = (over, &mut pages);
    // The pool may have little to give, and the lists a lot.
    pages.ask_to_trim();
}

/// Bytes of entries that may still be moved, while room is being made
/// ([`clear`]); no limit otherwise.
static MOVES: AtomicUsize = AtomicUsize::new(usize::MAX);
/// Bytes of chunks entries were moved into, in all.
static MOVED: AtomicUsize = AtomicUsize::new(0);
/// The free memory at `a` becomes a chunk of `class`.
#[inline]
fn mark(a: usize, class: usize) {
    // SAFETY: the chunk is free memory of the arena, ours alone until it is
    // handed out; both are written as atomics because the compactor may
    // read them at any time.
    unsafe {
        (*((a + RC_AT) as *const AtomicU32)).store(0, Relaxed);
        (*((a + CLASS_AT) as *const AtomicU16)).store(class as u16, Relaxed);
    }
    let (word, bit) = start_bit(a);
    word.store(word.load(Relaxed) | bit, Relaxed);
    let carved = &span(span_of(a)).carved;
    carved.store(carved.load(Relaxed) + class_size(class) as u32, Relaxed);
}

/// The word of the bitmap of chunk starts that has the bit for `p`, and
/// that bit. Only changed with [`PAGES`] held (or, in tests, by the one
/// owner of a private pool's spans), so a plain load and store change it:
/// a locked read-modify-write would wait for the stores just made to the
/// chunk, which are seldom in the cache.
#[inline]
fn start_bit(p: usize) -> (&'static AtomicU64, u64) {
    let s = span_of(p);
    let i = (p - span_base(s)) / STEP;
    (&starts(s)[i / 64], 1 << (i % 64))
}

/// Whether a chunk may be carved at `a`.
#[inline]
fn carvable(a: usize) -> bool {
    !in_evacuating(a) && !unit_head(a).drain.load(Relaxed)
}

impl Pages {
    const fn new() -> Self {
        Self {
            by_addr: BTreeMap::new(),
            by_len: Lengths(BTreeSet::new()),
            cold: BTreeSet::new(),
            next: 0,
            len: 0,
            draining: Vec::new(),
            shed: BTreeMap::new(),
            joined: BTreeSet::new(),
            parted: false,
            #[cfg(all(target_os = "linux", not(miri)))]
            join_next: 0,
            keeper: None,
            scratch: Vec::new(),
        }
    }

    /// Add the free extent of `len` bytes at `a`, merged with the free
    /// extents it touches in its unit.
    ///
    /// The pool's count is changed last, here and in the other changes to
    /// the pool: a locked instruction waits for every store before it, and
    /// those to a chunk or the bitmap of chunk starts seldom hit the cache.
    fn insert(&mut self, a: usize, len: usize) {
        self.place(a, len);
        COUNTS.pool.fetch_add(len, Relaxed);
    }

    /// [`insert`](Self::insert) but for the pool's count.
    fn place(&mut self, mut a: usize, mut len: usize) {
        debug_assert!(len > 0 && a.is_multiple_of(STEP) && len.is_multiple_of(STEP));
        let start = unit_start(a);
        let end = a + len;
        // The extent that ends at `a`, if `a` is not its unit's start (one
        // ending there is the unit before's).
        if a > start
            && let Some(&pl) = self.by_addr.get(&a)
        {
            self.unlink(a - pl, pl);
            a -= pl;
            len += pl;
        }
        // The extent that starts at `end`, grown in place: its end, its key,
        // stays.
        if end < start + unit()
            && let Some((&ne, nl)) = self.by_addr.range_mut(end + 1..).next()
            && ne - *nl == end
        {
            let old = *nl;
            *nl += len;
            self.by_len.remove(old, end);
            self.forget_shed(end);
            if carvable(a) {
                self.by_len.insert(old + len, a);
            }
            return;
        }
        self.link(a, len);
    }

    /// Put the extent of `len` bytes at `a` in the maps, as it is: the
    /// caller knows that no free extent of its unit touches it.
    #[inline]
    fn link(&mut self, a: usize, len: usize) {
        self.by_addr.insert(a + len, len);
        if carvable(a) {
            self.by_len.insert(len, a);
        }
    }

    /// Whatever of the extent at `a` was not resident will be again as it
    /// is used: it is to be carved, or merged into another.
    #[inline]
    fn forget_shed(&mut self, a: usize) {
        if !self.shed.is_empty()
            && let Some(n) = self.shed.remove(&a)
        {
            COUNTS.shed.fetch_sub(n, Relaxed);
            grew();
        }
    }

    /// The extent of `len` bytes at `a` is one no more (merged into
    /// another, or [removed](Self::remove)).
    #[inline]
    fn unlink(&mut self, a: usize, len: usize) {
        self.by_addr.remove(&(a + len));
        self.by_len.remove(len, a);
        self.forget_shed(a);
    }

    /// Take the first `cut` bytes of the extent of `len` bytes at `a` out
    /// of the pool, and leave the rest, if any, where it is: it touches no
    /// other extent, and its key in `by_addr` stays.
    #[inline]
    fn cut_front(&mut self, a: usize, len: usize, cut: usize) {
        debug_assert!(cut <= len);
        if cut == len {
            self.unlink(a, len);
        } else {
            self.by_len.remove(len, a);
            // Nothing cut (its span began evacuating): none of its pages
            // came back, so what was shed of it still is.
            if cut > 0 {
                self.forget_shed(a);
            }
            let rest = self
                .by_addr
                .get_mut(&(a + len))
                .expect("a free extent is in `by_addr`");
            *rest = len - cut;
            if carvable(a + cut) {
                self.by_len.insert(len - cut, a + cut);
            }
        }
        COUNTS.pool.fetch_sub(cut, Relaxed);
    }

    /// Take the extent of `len` bytes at `a` out of the pool.
    #[inline]
    fn remove(&mut self, a: usize, len: usize) {
        self.unlink(a, len);
        COUNTS.pool.fetch_sub(len, Relaxed);
    }

    /// The smallest extent chunks may be carved from that has `size`
    /// bytes, as its length and start; if there is none, the large classes'
    /// free chunks go back to the pool first, then units are made resident.
    fn fitting(&mut self, size: usize) -> (usize, usize) {
        loop {
            if let Some(extent) = self.by_len.first_from(size) {
                return extent;
            }
            if !self.consolidate() {
                self.warm();
            }
        }
    }

    /// Give the whole pages of free extents back to the kernel, the
    /// longest extents first, until about `want` bytes have gone; the
    /// extents stay in the pool, and their pages come back as they are
    /// carved. For when the process is over what it may hold and cannot
    /// wait for units to be emptied: it splits huge pages, which a unit
    /// given back whole does not. Returns the bytes given back.
    ///
    /// With `any`, the extents nothing can be carved from are taken too
    /// (those of spans being evacuated and of units being emptied), in
    /// address order: for memory that has stayed free because its unit
    /// cannot be emptied.
    fn shed(&mut self, want: usize, any: bool) -> usize {
        let page = super::large::page();
        let least = SHED_PAGES * page;
        let mut gone = 0;
        let mut picked = Vec::new();
        let mut pick = |a: usize, len: usize, shed: &BTreeMap<usize, usize>| {
            let from = a.next_multiple_of(page);
            let to = (a + len) & !(page - 1);
            if !shed.contains_key(&a) && to > from && to - from >= least {
                picked.push((a, from, to - from));
                gone += to - from;
            }
            gone < want
        };
        if any {
            for (&end, &len) in &self.by_addr {
                if !pick(end - len, len, &self.shed) {
                    break;
                }
            }
        } else {
            for (len, a) in self.by_len.iter_rev() {
                if len < 2 * least || !pick(a, len, &self.shed) {
                    break;
                }
            }
        }
        for (a, from, n) in picked {
            self.part(from);
            decommit(from, n);
            self.shed.insert(a, n);
        }
        COUNTS.shed.fetch_add(gone, Relaxed);
        gone
    }

    /// Put the extents that start in `[from, to)` among those chunks are
    /// carved from, or take them out, as [`carvable`] says now.
    fn relist(&mut self, from: usize, to: usize) {
        for (&end, &len) in self.by_addr.range(from + 1..) {
            let a = end - len;
            if a >= to {
                break;
            }
            if a < from {
                continue;
            }
            if carvable(a) {
                self.by_len.insert(len, a);
            } else {
                self.by_len.remove(len, a);
            }
        }
    }

    /// [`relist`](Self::relist) the extents that start in span `s`.
    fn relist_span(&mut self, s: usize) {
        let base = span_base(s);
        self.relist(base, base + SPAN);
    }

    /// Carve up to `n` chunks of `class`, at least one, and call `out` with
    /// each: from the
    /// smallest extent that fits one, so that large extents stay whole, and
    /// from a unit not resident yet only if none does.
    fn carve(&mut self, class: usize, n: usize, mut out: impl FnMut(usize)) {
        let size = class_size(class);
        let mut left = n.max(1);
        loop {
            let (len, a) = self.fitting(size);
            let before = left;
            let mut at = a;
            // An extent may run on into a span that is evacuating.
            while left > 0 && a + len - at >= size && carvable(at) {
                mark(at, class);
                out(at);
                at += size;
                left -= 1;
            }
            self.cut_front(a, len, at - a);
            COUNTS.carved.fetch_add(at - a, Relaxed);
            if left < before {
                return;
            }
        }
    }

    /// Carve one chunk for `size` bytes, above [`MAGAZINE_MAX`]: of the
    /// smallest extent that fits, all of it if it is no more than
    /// 1/[`ABSORB`] longer. Returns the chunk and its class.
    fn carve_large(&mut self, size: usize) -> (usize, usize) {
        loop {
            let (len, a) = self.fitting(size);
            if !carvable(a) {
                // Its span began evacuating a moment ago.
                self.by_len.remove(len, a);
                continue;
            }
            let chunk = if len - size <= slack(size) && len <= MAX_SLAB {
                len
            } else {
                size
            };
            let class = chunk / STEP - 1;
            mark(a, class);
            self.cut_front(a, len, chunk);
            COUNTS.carved.fetch_add(chunk, Relaxed);
            return (a, class);
        }
    }

    /// Give the free chunks of the classes without a magazine back to the
    /// pool, where they merge with their free neighbours and serve any
    /// class. Until nothing in the pool fits a chunk they wait in their
    /// classes' lists, so that a cache of one size never comes here.
    /// Returns whether there were any.
    fn consolidate(&mut self) -> bool {
        if FREE_LARGE.load(Relaxed) == 0 {
            return false;
        }
        let mut any = false;
        for (w, word) in LISTED.iter().enumerate() {
            for i in bits(word.swap(0, Relaxed)) {
                let class = w * 64 + i;
                let size = class_size(class);
                // Swapped for the emptied buffer of the last class, so that
                // short ones are not allocated again.
                let mut chunks = std::mem::take(&mut self.scratch);
                std::mem::swap(&mut CENTRAL[class].lock().free, &mut chunks);
                FREE_LARGE.fetch_sub(chunks.len() * size, Relaxed);
                // The chunks of an evacuating span are parked, as `evacuate`
                // would have, not uncarved: that span's free and carved
                // counts must only meet once all its chunks are back, or
                // `release` would uncarve one still in use. Its flag was up
                // before `evacuate` took this lock, so it reads true here
                // for every list `evacuate` has yet to walk.
                if chunks.iter().any(|&p| in_evacuating(p)) {
                    let mut list = CENTRAL[class].lock();
                    chunks.retain(|&p| {
                        let ours = in_evacuating(p);
                        if ours {
                            list.parked.push(p);
                        }
                        !ours
                    });
                }
                for p in chunks.drain(..) {
                    any = true;
                    self.uncarve(p, size);
                    span(span_of(p)).free.fetch_sub(size as u32, Relaxed);
                }
                trim_list(&mut chunks, LARGE_LIST_ROOM);
                self.scratch = chunks;
            }
        }
        any
    }

    /// The chunk of `size` bytes at `p` is a chunk no more: its bytes are
    /// a free extent.
    fn uncarve(&mut self, p: usize, size: usize) {
        // The word is read first, so that its miss overlaps the work on
        // the maps.
        let (word, bit) = start_bit(p);
        let w = word.load(Relaxed);
        self.place(p, size);
        word.store(w & !bit, Relaxed);
        let carved = &span(span_of(p)).carved;
        carved.store(carved.load(Relaxed) - size as u32, Relaxed);
        COUNTS.carved.fetch_sub(size, Relaxed);
        COUNTS.pool.fetch_add(size, Relaxed);
    }

    /// The chunks that start in span `s`, which are all free and in no list,
    /// are chunks no more. `runs` is their memory ([`runs_in`]).
    fn uncarve_span(&mut self, s: usize, runs: &[(usize, usize)]) {
        for word in starts(s) {
            word.store(0, Relaxed);
        }
        let bytes: usize = runs.iter().map(|&(_, len)| len).sum();
        debug_assert_eq!(span(s).carved.load(Relaxed) as usize, bytes);
        span(s).carved.store(0, Relaxed);
        COUNTS.carved.fetch_sub(bytes, Relaxed);
        for &(a, len) in runs {
            self.insert(a, len);
        }
    }

    /// Make one more unit resident: the lowest that is not, from a
    /// fresh region if there is none.
    fn warm(&mut self) {
        if self.cold.is_empty() {
            self.map_region();
        }
        let at = self.cold.pop_first().expect("a fresh region has units");
        COUNTS.unfit.fetch_max(pool(), Relaxed);
        self.ask_to_trim();
        COUNTS.mapped.fetch_add(unit(), Relaxed);
        self.insert(at, unit());
        // One more unit resident: if that is over the limit, the pages of
        // other free extents go back.
        #[cfg(all(target_os = "linux", not(miri)))]
        if let Some(over) = over_limit() {
            // Not the unit just made resident: it is about to be used.
            self.by_len.remove(unit(), at);
            self.shed(over, false);
            self.by_len.insert(unit(), at);
        }
        grew();
    }

    /// More memory is being taken: if plenty lies idle in the classes' lists
    /// meanwhile, because what is freed is of other sizes than what is
    /// stored, have the background thread turn that back into pool now
    /// ([`trim`]) rather than at its next [`maintain`]. A quarter of a second
    /// is long: at full speed a small cache is written anew in less.
    fn ask_to_trim(&self) {
        if FREE.load(Relaxed) > idle_allowed(COUNTS.mapped.load(Relaxed))
            && !TRIM_DUE.swap(true, Relaxed)
            && let Some(keeper) = &self.keeper
        {
            keeper.unpark();
        }
    }

    /// Give the units that are wholly free back to the kernel, whole, so
    /// that no unit in use is split.
    fn cool(&mut self) {
        let mut whole: Vec<usize> = self.by_len.from(unit()).map(|(_, a)| a).collect();
        whole.extend(
            self.draining
                .iter()
                .map(|&(h, _)| h)
                .filter(|&h| self.by_addr.get(&(h + unit())) == Some(&unit())),
        );
        for at in whole {
            self.remove(at, unit());
            self.part(at);
            decommit(at, unit());
            unit_head(at).drain.store(false, Relaxed);
            self.cold.insert(at);
            COUNTS.mapped.fetch_sub(unit(), Relaxed);
        }
        self.draining
            .retain(|&(h, _)| unit_head(h).drain.load(Relaxed));
    }

    /// Pick up to `n` huge pages' worth of units to [`join`], none of whose
    /// pages is, or is about to go, back with the kernel.
    #[cfg(all(target_os = "linux", not(miri)))]
    fn joinable(&mut self, n: usize) -> Vec<usize> {
        let (base, blocks) = (SLAB.base.load(Relaxed), self.next / HUGE);
        let mut picked = Vec::new();
        for _ in 0..blocks {
            if picked.len() == n {
                break;
            }
            let at = base + self.join_next % blocks * HUGE;
            self.join_next = self.join_next % blocks + 1;
            let block = at..at + HUGE;
            if self.joined.contains(&at)
                || self.cold.range(block.clone()).next().is_some()
                || self.shed.range(block.clone()).next().is_some()
                || block
                    .step_by(unit())
                    .any(|u| unit_head(u).drain.load(Relaxed))
            {
                continue;
            }
            advise_huge(at, HUGE, true);
            self.joined.insert(at);
            picked.push(at);
        }
        picked
    }

    /// The page at `p` and others of its unit, all free, are about to go
    /// back to the kernel ([`decommit`]): the units it was [`join`]ed with
    /// are on small pages again.
    ///
    /// The huge page is split here, or nothing would be gained: with only a
    /// part of it unmapped the kernel no longer counts that part as the
    /// process's, but keeps the page whole until the machine runs short.
    /// `MADV_FREE` of less than a huge page splits it at once (some 0.2 ms).
    #[inline]
    fn part(&mut self, p: usize) {
        if !self.joined.is_empty() && self.unjoin(p) {
            self.parted = true;
            #[cfg(all(target_os = "linux", not(miri)))]
            // SAFETY: a whole page of the slab's reservation, which nobody
            // uses (the caller's contract): it may lose what it holds. A
            // refusal leaves the split to the kernel.
            unsafe {
                libc::madvise(
                    p as *mut libc::c_void,
                    super::large::page(),
                    libc::MADV_FREE,
                );
            }
        }
    }

    /// The units around `p` are not, or not to stay, [`join`]ed: the kernel
    /// is not to fill a hole among them to make a huge page of them. Whether
    /// they were.
    fn unjoin(&mut self, p: usize) -> bool {
        let base = SLAB.base.load(Relaxed);
        let at = base + ((p - base) & !(HUGE - 1));
        let was = self.joined.remove(&at);
        if was {
            advise_huge(at, HUGE, false);
        }
        was
    }

    /// Make the next region of the reservation usable; its units are
    /// not resident until they are touched.
    fn map_region(&mut self) {
        if self.len == 0 {
            let (base, len) = reserve();
            let spans = len >> SPAN_SHIFT;
            let meta = map_anon(spans * std::mem::size_of::<Span>());
            let bits = map_reserved(spans * std::mem::size_of::<[AtomicU64; WORDS]>());
            SLAB.base.store(base, Relaxed);
            SLAB.spans.store(meta.as_ptr() as usize, Relaxed);
            SLAB.starts.store(bits.as_ptr() as usize, Relaxed);
            self.len = len;
        }
        assert!(
            self.next + REGION <= self.len,
            "the slab's address space is used up"
        );
        let at = SLAB.base.load(Relaxed) + self.next;
        self.next += REGION;
        commit(at, REGION);
        // The bitmaps of its spans: usable no sooner, as for the largest
        // reservation they are 4 GiB, more than some systems let a process
        // have writable, used or not.
        let bits = std::mem::size_of::<[AtomicU64; WORDS]>();
        let first = SLAB.starts.load(Relaxed) + span_of(at) * bits;
        make_usable(first, (REGION >> SPAN_SHIFT) * bits);
        self.cold.extend((at..at + REGION).step_by(unit()));
    }
}

/// Address space for the slab, and as much again for the large entries: the
/// start of each and their length in bytes, all multiples of [`REGION`]. It is
/// 512 GiB, or as much as the system lets us (`ulimit -v`) with some left for
/// the rest of the program. Reserved for both at once, or the first to ask
/// would take what the other cannot do without. Only reserved: it is made
/// usable as it is needed ([`commit`]).
#[cfg(all(unix, not(miri)))]
pub(super) fn reserved() -> ([usize; 2], usize) {
    static AREAS: std::sync::OnceLock<([usize; 2], usize)> = std::sync::OnceLock::new();
    *AREAS.get_or_init(|| {
        let mut len: usize = 1 << 39;
        loop {
            assert!(len > 0, "cannot reserve address space for entries");
            let all = 2 * len + len / 2 + REGION;
            let Some(p) = try_map(all, libc::PROT_NONE, libc::MAP_NORESERVE) else {
                len = (len - len / 8) & !(REGION - 1);
                continue;
            };
            let base = (p.as_ptr() as usize).next_multiple_of(REGION);
            let end = base + 2 * len;
            // SAFETY: what is left over after the two areas, a part of the
            // mapping just made, which nothing uses.
            unsafe { libc::munmap(end as *mut libc::c_void, p.as_ptr() as usize + all - end) };
            return ([base, base + len], len);
        }
    })
}

/// The slab's address space, as its start and length in bytes.
fn reserve() -> (usize, usize) {
    #[cfg(all(unix, not(miri)))]
    {
        let ([base, _], len) = reserved();
        (base, len)
    }
    #[cfg(any(not(unix), miri))]
    {
        // Miri and other targets: an ordinary allocation, small, usable
        // all at once.
        let len: usize = if cfg!(miri) { 64 << 20 } else { 4 << 30 };
        let layout = std::alloc::Layout::from_size_align(len, REGION).expect("slab layout");
        // SAFETY: nonzero-sized layout; leaked on purpose.
        let p = unsafe { std::alloc::alloc(layout) };
        if p.is_null() {
            std::alloc::handle_alloc_error(layout);
        }
        (p as usize, len)
    }
}

/// Make `len` reserved bytes at `addr` usable: on huge pages if the kernel
/// will, unless the units are spans.
fn commit(addr: usize, len: usize) {
    make_usable(addr, len);
    advise_huge(addr, len, unit() == HUGE);
}

/// Whether the kernel is to back `len` bytes at `addr`, of the arena or of the
/// large entries', with huge pages.
pub(super) fn advise_huge(addr: usize, len: usize, yes: bool) {
    #[cfg(all(target_os = "linux", not(miri)))]
    // SAFETY: the range lies in one of the two reservations; what it holds
    // stays as it is.
    unsafe {
        let advice = [libc::MADV_NOHUGEPAGE, libc::MADV_HUGEPAGE][usize::from(yes)];
        libc::madvise(addr as *mut libc::c_void, len, advice);
    }
    #[cfg(not(all(target_os = "linux", not(miri))))]
    let _ = (addr, len, yes);
}

/// Put units of a small cache ([`use_small_units`]) on huge pages where
/// that costs no memory: 2 MiB of them, all taken. The kernel copies them
/// into one huge page (`MADV_COLLAPSE`, since Linux 6.1). What the process
/// holds grows only by pages of the pool that were never touched, which are
/// counted as resident as it is and are few when this is called. A unit can
/// still be given back alone: that splits the page again ([`Pages::part`]).
///
/// On small pages even a cache of 64 MiB has eight times the pages the
/// CPU's second-level TLB holds, and nearly every key looked up is a walk:
/// writes and warmed reads at 120 MiB took an eighth longer.
///
/// A few at a time: whoever touches one meanwhile waits for the copy, a
/// fraction of a millisecond. The caller holds [`EVACUATIONS`], so that no
/// unit goes back meanwhile. Pages of a free extent might ([`Pages::shed`]):
/// that withdraws the advice first, without which the kernel refuses.
#[cfg(all(target_os = "linux", not(miri)))]
fn join(_: &mut Evacuations) {
    /// Huge pages one call makes, at most.
    const AT_ONCE: usize = 4;
    /// Refusals in a row after which it is not tried again: the kernel is
    /// too old, or has no huge page to give.
    const REFUSALS: usize = 16;
    static REFUSED: AtomicUsize = AtomicUsize::new(0);
    if unit() == HUGE || REFUSED.load(Relaxed) >= REFUSALS {
        return;
    }
    let picked = PAGES.lock().joinable(AT_ONCE);
    for at in picked {
        // SAFETY: the range lies in the slab's reservation; the kernel moves
        // its bytes to other memory, and whoever reads or writes them
        // meanwhile waits.
        let r = unsafe { libc::madvise(at as *mut libc::c_void, HUGE, libc::MADV_COLLAPSE) };
        if r == 0 {
            REFUSED.store(0, Relaxed);
        } else {
            REFUSED.fetch_add(1, Relaxed);
            // Not `part`: what is there is in use.
            PAGES.lock().unjoin(at);
        }
    }
}

/// `len` bytes of zeroed memory, page-aligned, of which a range can be used
/// once [`make_usable`] was called for it. For the life of the process.
fn map_reserved(len: usize) -> NonNull<u8> {
    #[cfg(all(unix, not(miri)))]
    return try_map(len, libc::PROT_NONE, 0)
        .unwrap_or_else(|| std::alloc::handle_alloc_error(anon_layout(len)));
    #[cfg(any(not(unix), miri))]
    map_anon(len)
}

/// Make whole pages of a reservation readable and writable.
pub(super) fn make_usable(addr: usize, len: usize) {
    #[cfg(all(unix, not(miri)))]
    // SAFETY: the range lies in a reservation of the slab's or of the large
    // entries', not in use yet.
    unsafe {
        let access = libc::PROT_READ | libc::PROT_WRITE;
        if libc::mprotect(addr as *mut libc::c_void, len, access) != 0 {
            std::alloc::handle_alloc_error(anon_layout(len));
        }
    }
    #[cfg(any(not(unix), miri))]
    let _ = (addr, len);
}

/// Hand `len` bytes at `addr`, free and unused, back to the kernel. They
/// stay mapped, and read as zeros when next touched.
pub(super) fn decommit(addr: usize, len: usize) {
    #[cfg(all(target_os = "linux", not(miri)))]
    // SAFETY: the range lies in the slab's reservation or the large entries'
    // and holds nothing in use.
    unsafe {
        libc::madvise(addr as *mut libc::c_void, len, libc::MADV_DONTNEED);
    }
    #[cfg(not(all(target_os = "linux", not(miri))))]
    let _ = (addr, len);
}

/// One class's side of the slab.
struct Class {
    /// Free chunks, in spans that are not evacuating.
    free: Vec<usize>,
    /// Free chunks of evacuating spans, kept out of `free`.
    parked: Vec<usize>,
}

static CENTRAL: [Mutex<Class>; CLASSES] = [const {
    Mutex::new(Class {
        free: Vec::new(),
        parked: Vec::new(),
    })
}; CLASSES];

impl Class {
    /// Take a free chunk off the list.
    #[inline]
    fn pop(&mut self, size: usize) -> Option<usize> {
        let mut chunk = None;
        self.pop_many(1, size, |p| chunk = Some(p));
        chunk
    }

    /// Take up to `n` free chunks off the list, the last to come first, and
    /// call `out` with each. Returns how many there were.
    ///
    /// The counts change once for all of them, or for each run of chunks of
    /// one span: a locked instruction per chunk and count was most of what a
    /// refill cost. They may lag as long as the class is locked: whoever
    /// goes by a span's count takes that lock after it has stopped the span
    /// from being used ([`evacuate`]).
    #[inline]
    fn pop_many(&mut self, n: usize, size: usize, mut out: impl FnMut(usize)) -> usize {
        let left = self.free.len().saturating_sub(n);
        let taken = self.free.len() - left;
        if taken == 0 {
            return 0;
        }
        let mut run = Run::new(size);
        for &p in self.free[left..].iter().rev() {
            run.add(p, |s, bytes| {
                s.free.fetch_sub(bytes, Relaxed);
            });
            out(p);
        }
        run.end(|s, bytes| {
            s.free.fetch_sub(bytes, Relaxed);
        });
        self.free.truncate(left);
        listed(size).fetch_sub(taken * size, Relaxed);
        taken
    }

    /// Take back `chunks` of this class, counted as in
    /// [`pop_many`](Self::pop_many).
    #[inline]
    fn push_many(&mut self, chunks: impl Iterator<Item = usize>, size: usize) {
        let had = self.free.len();
        let mut run = Run::new(size);
        for p in chunks {
            run.add(p, |s, bytes| {
                s.free.fetch_add(bytes, Relaxed);
            });
            if in_evacuating(p) {
                self.parked.push(p);
            } else {
                self.free.push(p);
            }
        }
        run.end(|s, bytes| {
            s.free.fetch_add(bytes, Relaxed);
        });
        let listed = self.free.len() - had;
        if listed > 0 {
            count_listed(listed, size);
        }
    }
}

/// Give the free chunk `p` back to the list of `class`.
#[inline]
fn put_back(p: usize, class: usize) {
    CENTRAL[class]
        .lock()
        .push_many(std::iter::once(p), class_size(class));
}

/// Chunks of `size` bytes that follow each other in one span, for its count
/// of free bytes to change once.
struct Run {
    size: u32,
    span: usize,
    bytes: u32,
}

impl Run {
    #[inline(always)]
    fn new(size: usize) -> Self {
        Self {
            size: size as u32,
            span: 0,
            bytes: 0,
        }
    }

    /// Chunk `p` comes next: `count` what came before it if that is of
    /// another span.
    #[inline(always)]
    fn add(&mut self, p: usize, count: impl FnOnce(&Span, u32)) {
        let s = span_of(p);
        if s != self.span {
            self.end(count);
            self.span = s;
            self.bytes = 0;
        }
        self.bytes += self.size;
    }

    #[inline(always)]
    fn end(&self, count: impl FnOnce(&Span, u32)) {
        if self.bytes != 0 {
            count(span(self.span), self.bytes);
        }
    }
}

/// The classes above [`MAGAZINE_MAX`] whose lists may hold chunks: a bit
/// each, set under the class's lock when one is pushed and cleared under it
/// when there are none ([`trim_lists`]), or with the pool's lock held by
/// [`Pages::consolidate`], which then looks.
static LISTED: [AtomicU64; CLASSES / 64] = [const { AtomicU64::new(0) }; CLASSES / 64];

/// Count `n` chunks of `size` bytes that have just gone on their class's
/// list (not parked).
#[inline]
fn count_listed(n: usize, size: usize) {
    listed(size).fetch_add(n * size, Relaxed);
    if size > MAGAZINE_MAX {
        let class = size / STEP - 1;
        let (word, bit) = (&LISTED[class / 64], 1 << (class % 64));
        // Most often set already: a load is cheaper than a locked `or`.
        if word.load(Relaxed) & bit == 0 {
            word.fetch_or(bit, Relaxed);
        }
    }
}

/// The count of listed bytes that chunks of `size` bytes belong to.
#[inline]
fn listed(size: usize) -> &'static AtomicUsize {
    if size > MAGAZINE_MAX {
        &FREE_LARGE
    } else {
        &FREE
    }
}

/// Whether the bit of `class`, one without a magazine, is set in [`LISTED`].
#[inline]
fn is_listed(class: usize) -> bool {
    LISTED[class / 64].load(Relaxed) & (1 << (class % 64)) != 0
}

/// A chunk for `class` and the class it is of: off the class's list, or
/// carved if the list is empty.
fn take(class: usize) -> (usize, usize) {
    let size = class_size(class);
    // A class without a magazine whose bit in `LISTED` is clear has an
    // empty list: its lock need not be taken to see that.
    if (size <= MAGAZINE_MAX || is_listed(class))
        && let Some(p) = CENTRAL[class].lock().pop(size)
    {
        return (p, class);
    }
    carve(class)
}

/// A chunk carved for `class` and its class (see [`Pages::carve_large`]).
fn carve(class: usize) -> (usize, usize) {
    let size = class_size(class);
    // Not under the class's lock: carving takes the pool's.
    let mut pages = PAGES.lock();
    if size > MAGAZINE_MAX {
        return pages.carve_large(size);
    }
    let mut chunk = 0;
    pages.carve(class, 1, |p| chunk = p);
    (chunk, class)
}

/// Take up to `n` chunks of `class`, at least one, off its list, or carve
/// them if the list is empty, and call `out` with each.
fn refill(class: usize, n: usize, mut out: impl FnMut(usize)) {
    let taken = CENTRAL[class]
        .lock()
        .pop_many(n, class_size(class), &mut out);
    if taken == 0 {
        PAGES.lock().carve(class, n, out);
    }
}

/// A fresh private mapping of `len` bytes, page-aligned, that nothing else
/// refers to, unless the system refuses. `flags` come on top of those that
/// make it one.
#[cfg(all(unix, not(miri)))]
pub(super) fn try_map(len: usize, access: libc::c_int, flags: libc::c_int) -> Option<NonNull<u8>> {
    let flags = libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | flags;
    // SAFETY: the kernel picks an address where nothing is mapped yet.
    let p = unsafe { libc::mmap(std::ptr::null_mut(), len, access, flags, -1, 0) };
    if p == libc::MAP_FAILED {
        return None;
    }
    NonNull::new(p.cast())
}

/// `len` bytes of zeroed memory straight from the kernel, page-aligned and
/// outside every allocator's arena, so unmapping it returns it at once.
/// Release with [`unmap`] and the same `len`.
pub fn map_anon(len: usize) -> NonNull<u8> {
    #[cfg(all(unix, not(miri)))]
    return try_map(len, libc::PROT_READ | libc::PROT_WRITE, libc::MAP_NORESERVE)
        .unwrap_or_else(|| std::alloc::handle_alloc_error(anon_layout(len)));
    #[cfg(any(not(unix), miri))]
    // SAFETY: `anon_layout` is nonzero-sized and valid.
    unsafe {
        let p = std::alloc::alloc_zeroed(anon_layout(len));
        NonNull::new(p).unwrap_or_else(|| std::alloc::handle_alloc_error(anon_layout(len)))
    }
}

/// [`map_anon`], on huge pages where that pays: `len` of at least one huge
/// page. The mapping then starts on a huge page boundary (the slack around
/// it is unmapped again), so every whole huge page of it can be one, and is
/// advised `MADV_HUGEPAGE`. For memory read at random addresses, as the index's
/// buckets are: on small pages nearly every lookup misses the dTLB. Release
/// with [`unmap`] and the same `len`.
pub fn map_huge(len: usize) -> NonNull<u8> {
    #[cfg(all(target_os = "linux", not(miri)))]
    if len >= HUGE {
        let p = map_anon(len + HUGE).as_ptr() as usize;
        let start = p.next_multiple_of(HUGE);
        let head = start - p;
        // SAFETY: the slack before `start` and after `start + len` is ours
        // and unused; what is left is advised and nothing else.
        unsafe {
            if head > 0 {
                libc::munmap(p as *mut libc::c_void, head);
            }
            // Never empty: `head` is under a huge page.
            libc::munmap((start + len) as *mut libc::c_void, HUGE - head);
            libc::madvise(start as *mut libc::c_void, len, libc::MADV_HUGEPAGE);
            return NonNull::new_unchecked(start as *mut u8);
        }
    }
    map_anon(len)
}

/// Return memory from [`map_anon`] or [`map_huge`].
///
/// # Safety
/// `p` and `len` must come from one [`map_anon`] call, and nothing may use
/// the memory afterwards.
pub unsafe fn unmap(p: NonNull<u8>, len: usize) {
    #[cfg(all(unix, not(miri)))]
    // SAFETY: the caller's contract: a whole mapping, used no more.
    unsafe {
        libc::munmap(p.as_ptr().cast(), len);
    }
    #[cfg(any(not(unix), miri))]
    // SAFETY: the caller's contract: one `alloc_zeroed` with this layout.
    unsafe {
        std::alloc::dealloc(p.as_ptr(), anon_layout(len));
    }
}

/// The layout [`map_anon`] stands for: page-aligned `len` bytes.
fn anon_layout(len: usize) -> std::alloc::Layout {
    std::alloc::Layout::from_size_align(len, 4096).expect("mapping layout")
}

/// Per-thread chunk caches: one list per class that has a magazine, and
/// a few free chunks of the classes above [`MAGAZINE_MAX`] ([`Kept`]);
/// drained to [`CENTRAL`] when the thread exits.
struct Magazines {
    small: [Magazine; MAGAZINES],
    large: Kept,
    /// [`Settled::begun`] when [`yield_thread_cache`] last emptied it.
    begun: usize,
}

/// The free chunks of one class that a thread keeps: a stack, so that the
/// chunk freed last, whose lines are the likeliest to be in the CPU's
/// cache, is handed out first. An array of pointers rather than a list
/// through the chunks, which would touch one more chunk each time.
///
/// Its length and room are kept beside the pointer, and the room is 0 until
/// it has an array: taking a chunk or keeping one is one compare, and
/// everything else is out of line ([`alloc_slow`], [`free_slow`]).
struct Magazine {
    /// `room` words, of which the first `len` are chunks; null while `room`
    /// is 0.
    chunks: *mut usize,
    len: u32,
    room: u32,
}

impl Magazine {
    const EMPTY: Self = Self {
        chunks: std::ptr::null_mut(),
        len: 0,
        room: 0,
    };

    #[inline(always)]
    fn pop(&mut self) -> Option<usize> {
        self.len = self.len.checked_sub(1)?;
        // SAFETY: the first `len` words, this one among them until now, are
        // chunks.
        Some(unsafe { *self.chunks.add(self.len as usize) })
    }

    /// Fetch the lines of the chunk that is next to go, `size` bytes, for
    /// writing: by the time it is taken they are in, as tcmalloc does for
    /// two lines. It was freed a while ago, a flush's worth of writes, and
    /// the stores that fill it are otherwise waited for one miss after the
    /// other by the next locked instruction, the shard's mutex.
    #[inline(always)]
    fn warm_next(&self, size: usize) {
        if self.len > 0 {
            // SAFETY: as in `pop`.
            let p = unsafe { *self.chunks.add(self.len as usize - 1) };
            // The value that fills a longer one is written past the caches
            // (`NT_MIN`), but for its first bytes.
            let size = if size > WARM_MAX { 1 } else { size };
            for at in (0..size).step_by(64) {
                mem::prefetch_write((p + at) as *const u8);
            }
            // The line the last bytes are in, if the chunk starts mid-line.
            mem::prefetch_write((p + size - 1) as *const u8);
        }
    }

    /// Keep `p`, unless there is no room.
    #[inline(always)]
    fn push(&mut self, p: usize) -> bool {
        if self.len == self.room {
            return false;
        }
        // SAFETY: `len` is below `room`, the array's length.
        unsafe { *self.chunks.add(self.len as usize) = p };
        self.len += 1;
        true
    }

    /// Have an array, for the magazine of `class`: room for two batches.
    fn open(&mut self, class: usize) {
        if self.room == 0 {
            let room = 2 * batch(class);
            self.chunks = Box::into_raw(vec![0_usize; room].into_boxed_slice()).cast();
            self.room = room as u32;
        }
    }

    /// A batch of chunks of `class`, off its list or carved: one to hand
    /// out, and the rest kept. The magazine is empty.
    fn refill(&mut self, class: usize) -> usize {
        self.open(class);
        refill(class, batch(class), |p| {
            let kept = self.push(p);
            debug_assert!(kept, "a batch fits an empty magazine");
        });
        self.pop().expect("at least one")
    }

    /// Give all but the `keep` chunks freed last back to the list of
    /// `class`.
    fn flush(&mut self, class: usize, keep: usize) {
        let out = (self.len as usize).saturating_sub(keep);
        if out == 0 {
            return;
        }
        // SAFETY: the first `len` words are initialised and the magazine's.
        let chunks = unsafe { std::slice::from_raw_parts_mut(self.chunks, self.len as usize) };
        let size = class_size(class);
        CENTRAL[class]
            .lock()
            .push_many(chunks[..out].iter().copied(), size);
        chunks.copy_within(out.., 0);
        self.len -= out as u32;
    }
}

impl Drop for Magazine {
    fn drop(&mut self) {
        if self.room > 0 {
            let array = std::ptr::slice_from_raw_parts_mut(self.chunks, self.room as usize);
            // SAFETY: made by `open` as a box of `room` words.
            drop(unsafe { Box::from_raw(array) });
        }
    }
}

/// Free chunks above [`MAGAZINE_MAX`] that a thread keeps for its own next
/// allocations, at most [`KEEP_CHUNKS`] of them and [`Settled::keep`] in all:
/// a magazine bounded in bytes rather than one per class, since these
/// classes are many and their chunks long. A writer frees about as many
/// chunks as it allocates (what it replaced or evicted, when its epoch
/// flush frees them), so without these each write of a large value took
/// its class's lock twice, or the pool's when the list was empty, and
/// several workers writing one size queued on that one lock
/// (docs/performance.md, round 42). Like the magazines, they move to and
/// from the lists several chunks to a lock, and are not counted as free
/// anywhere: the cache charges them as resident memory no entry holds.
struct Kept {
    /// Chunks and their classes, the most recently freed last.
    chunks: Vec<(usize, u16)>,
    bytes: usize,
    /// The class the last refill was for.
    last: u16,
}

impl Kept {
    const fn new() -> Self {
        Self {
            chunks: Vec::new(),
            bytes: 0,
            last: u16::MAX,
        }
    }

    /// A chunk for `class` and its class: a kept one of its own class or
    /// the shortest up to [`slack`] longer, as a carved chunk may be; else
    /// off the class's list, with up to half of what may be kept of the
    /// chunks behind it; else carved. `limit` is [`Settled::keep`].
    #[inline]
    fn take(&mut self, class: usize, limit: usize) -> (usize, usize) {
        let size = class_size(class);
        let most = size + slack(size);
        let mut best: Option<(usize, usize)> = None;
        for (i, &(_, c)) in self.chunks.iter().enumerate().rev() {
            let len = class_size(c as usize);
            if len == size {
                best = Some((i, len));
                break;
            }
            if len > size && len <= most && best.is_none_or(|(_, b)| len < b) {
                best = Some((i, len));
            }
        }
        if let Some((i, len)) = best {
            let (p, c) = self.chunks.remove(i);
            self.bytes -= len;
            return (p, c as usize);
        }
        self.refill(class, limit)
    }

    /// A chunk of `class` off its list, and up to half the room left here
    /// filled from the same list under the same lock; or carved, as many
    /// at once if the last refill was for this class too. A cache of one
    /// value size carves one chunk in five: its lists are emptied into the
    /// pool whenever nothing in the pool fits, and its writes then find
    /// them empty until the frees catch up.
    #[cold]
    fn refill(&mut self, class: usize, limit: usize) -> (usize, usize) {
        let size = class_size(class);
        let room = limit.saturating_sub(self.bytes) / 2;
        let more = (room / size).min((KEEP_CHUNKS - self.chunks.len()) / 2);
        let again = std::mem::replace(&mut self.last, class as u16) == class as u16;
        if is_listed(class) {
            let mut first = None;
            CENTRAL[class].lock().pop_many(1 + more, size, |p| {
                if first.is_none() {
                    first = Some(p);
                } else {
                    self.chunks.push((p, class as u16));
                    self.bytes += size;
                }
            });
            if let Some(p) = first {
                return (p, class);
            }
        }
        if !again || more == 0 {
            return carve(class);
        }
        let mut pages = PAGES.lock();
        let first = pages.carve_large(size);
        for _ in 0..more {
            let (q, c) = pages.carve_large(size);
            self.chunks.push((q, c as u16));
            self.bytes += class_size(c);
        }
        first
    }

    /// Keep the free chunk `p` of `class`. When that is past the bounds,
    /// the older half goes back to the lists first, a lock per class.
    #[inline]
    fn keep(&mut self, p: usize, class: usize, limit: usize) {
        let size = class_size(class);
        if self.chunks.len() == KEEP_CHUNKS || self.bytes + size > limit {
            self.spill((self.chunks.len() / 2).max(1));
            if self.bytes + size > limit {
                // Longer than may be kept at all (a small cache).
                put_back(p, class);
                return;
            }
        }
        self.chunks.push((p, class as u16));
        self.bytes += size;
    }

    /// Give the `n` oldest kept chunks (all, if `n` is more) back to their
    /// classes' lists, taking each class's lock once.
    #[cold]
    fn spill(&mut self, n: usize) {
        let n = n.min(self.chunks.len());
        let out = &mut self.chunks[..n];
        out.sort_unstable_by_key(|&(_, class)| class);
        for run in out.chunk_by(|a, b| a.1 == b.1) {
            let class = run[0].1 as usize;
            let size = class_size(class);
            self.bytes -= size * run.len();
            CENTRAL[class]
                .lock()
                .push_many(run.iter().map(|&(p, _)| p), size);
        }
        self.chunks.drain(..n);
    }
}

/// The most a thread keeps of the chunks above [`MAGAZINE_MAX`] ([`Kept`]),
/// in bytes ([`Settled::keep`]) and in chunks.
const KEEP_MAX: usize = 128 << 10;
const KEEP_CHUNKS: usize = 32;

/// Size what each thread keeps of the chunks above [`MAGAZINE_MAX`] to a
/// cache of `capacity` bytes: 1/1024 of it, up to 128 KiB. It is resident
/// memory no entry holds, which the cache takes off its entries' budget,
/// so a small cache keeps less.
pub(crate) fn keep_for(capacity: usize) {
    SLAB.keep.store((capacity / 1024).min(KEEP_MAX), Relaxed);
}

impl Magazines {
    fn flush(&mut self) {
        for (class, m) in self.small.iter_mut().enumerate() {
            m.flush(class, 0);
        }
        self.large.spill(usize::MAX);
    }
}

impl Drop for Magazines {
    fn drop(&mut self) {
        self.flush();
    }
}

thread_local! {
    static MAG: UnsafeCell<Magazines> = const {
        UnsafeCell::new(Magazines {
            small: [Magazine::EMPTY; MAGAZINES],
            large: Kept::new(),
            begun: 0,
        })
    };
}

/// `f` with the calling thread's magazines; an error while the thread is
/// tearing down its thread-locals (an epoch flush on exit frees through
/// here): the lists serve it then.
///
/// `f` must not come back here. It has no way to but through this module:
/// what it calls takes the slab's locks and the global allocator, neither
/// of which uses the slab.
#[inline(always)]
fn with_mag<R>(f: impl FnOnce(&mut Magazines) -> R) -> Result<R, std::thread::AccessError> {
    // SAFETY: only this thread reaches its magazines, and only here, never
    // twice at a time (see above).
    MAG.try_with(|m| f(unsafe { &mut *m.get() }))
}

/// A [`STEP`]-aligned chunk of at least `size` bytes and its class, which
/// [`free`] takes back, or `None` for sizes beyond [`MAX_SLAB`]. The `u16`
/// at [`CLASS_AT`] holds the class, and the `u32` at [`RC_AT`] is zero.
#[inline]
pub fn alloc(size: usize) -> Option<(NonNull<u8>, u16)> {
    let class = class_of(size)?;
    let kept = if class < MAGAZINES {
        with_mag(|m| {
            let m = &mut m.small[class];
            let p = m.pop();
            m.warm_next(class_size(class));
            p
        })
        .ok()
        .flatten()
    } else {
        None
    };
    let (p, class) = match kept {
        Some(p) if SLAB.evacuating.load(Relaxed) == 0 => (p, class),
        kept => alloc_slow(kept, class),
    };
    debug_assert_eq!(p % STEP, 0);
    // SAFETY: chunk addresses lie in the slab's reservation, never null.
    Some((
        unsafe { NonNull::new_unchecked(p as *mut u8) },
        class as u16,
    ))
}

/// The rest of [`alloc`]: `kept` came out of the magazine while spans are
/// evacuating, or is `None` if it was empty or the class has none.
#[inline(never)]
fn alloc_slow(mut kept: Option<usize>, class: usize) -> (usize, usize) {
    loop {
        let (p, class) = match kept.take() {
            Some(p) => (p, class),
            None => with_mag(|m| match m.small.get_mut(class) {
                Some(m) => (m.pop().unwrap_or_else(|| m.refill(class)), class),
                None => m.large.take(class, SLAB.keep.load(Relaxed)),
            })
            .unwrap_or_else(|_| take(class)),
        };
        // A chunk cached, or popped, as its span began evacuating goes back
        // rather than start an entry that would have to move.
        if SLAB.evacuating.load(Relaxed) != 0 && in_evacuating(p) {
            put_back(p, class);
            continue;
        }
        return (p, class);
    }
}

/// Give this thread's cached chunks back to their classes. A thread that
/// frees chunks without allocating (the thread moving entries), or that
/// went idle, would otherwise keep them for good, and a span with one of
/// them cached can never be emptied.
pub fn flush_thread_cache() {
    let _ = with_mag(Magazines::flush);
}

/// [`flush_thread_cache`] if evacuations have begun since this thread last
/// did: chunks of sizes a writer seldom writes stay cached however busy it
/// is, and would keep their spans from emptying.
#[inline]
pub(crate) fn yield_thread_cache() {
    let begun = SLAB.begun.load(Relaxed);
    let _ = with_mag(|m| {
        if m.begun != begun {
            m.begun = begun;
            m.flush();
        }
    });
}

/// A chunk for an entry of `size` bytes moving out of an evacuating span,
/// and its class: off a class's list or carved, so never in an evacuating
/// span, and as tight as a new entry's (the entry may have been given a
/// longer one).
pub(crate) fn alloc_moved(size: usize) -> (NonNull<u8>, u16) {
    MOVED.fetch_add(size, Relaxed);
    let class = class_of(size).expect("a slab entry");
    let (p, class) = loop {
        let (p, class) = take(class);
        if !in_evacuating(p) {
            break (p, class);
        }
        put_back(p, class);
    };
    // SAFETY: as in `alloc`.
    (
        unsafe { NonNull::new_unchecked(p as *mut u8) },
        class as u16,
    )
}

/// Return a chunk to its class. `p` must come from [`alloc`] with this
/// `class` and not have been freed since, and the `u32` at [`RC_AT`] must
/// be zero again.
#[inline]
pub fn free(p: NonNull<u8>, class: u16) {
    let class = class as usize;
    debug_assert!(class < CLASSES);
    let p = p.as_ptr() as usize;
    debug_assert!(!in_use(p));
    if class < MAGAZINES
        && SLAB.evacuating.load(Relaxed) == 0
        && with_mag(|m| m.small[class].push(p)).unwrap_or(false)
    {
        return;
    }
    free_slow(p, class);
}

/// The rest of [`free`]: spans are evacuating, or the magazine has no room
/// for `p`, or the class has none.
#[inline(never)]
fn free_slow(p: usize, class: usize) {
    let kept = !(SLAB.evacuating.load(Relaxed) != 0 && in_evacuating(p))
        && with_mag(|m| match m.small.get_mut(class) {
            Some(m) => {
                m.open(class);
                if m.len == m.room {
                    m.flush(class, batch(class));
                }
                m.push(p);
            }
            None => m.large.keep(p, class, SLAB.keep.load(Relaxed)),
        })
        .is_ok();
    if !kept {
        put_back(p, class);
    }
}

/// What the slab holds.
#[derive(Clone, Copy, Debug, Default)]
pub struct Usage {
    /// Bytes of the slab that are resident: chunks and the pool, less the
    /// pages of free extents given back to the kernel under pressure.
    pub mapped: usize,
    /// Bytes of the pool, which a chunk of any class can be carved from:
    /// free extents in resident units, and the free chunks of the
    /// classes without a magazine.
    pub pool: usize,
    /// Bytes of free chunks in the other classes' lists, which only their
    /// class can take.
    pub free: usize,
    /// Spans evacuating.
    pub evacuating: usize,
    /// Bytes of chunks that entries were moved into since the start.
    pub moved: usize,
}

/// Resident bytes of the pool, the large classes' free chunks included
/// ([`Usage::pool`]).
#[inline]
fn pool() -> usize {
    (COUNTS.pool.load(Relaxed) + FREE_LARGE.load(Relaxed)).saturating_sub(COUNTS.shed.load(Relaxed))
}

/// How much of the pool was of no use to the chunk that made the arena grow,
/// at the most, since the last call: what the pool holds beyond that will
/// serve chunks before more memory is taken. `None` if it did not grow.
pub(crate) fn unfit() -> Option<usize> {
    Some(COUNTS.unfit.swap(0, Relaxed)).filter(|&n| n != 0)
}

pub fn usage() -> Usage {
    Usage {
        mapped: COUNTS
            .mapped
            .load(Relaxed)
            .saturating_sub(COUNTS.shed.load(Relaxed)),
        pool: pool(),
        free: FREE.load(Relaxed),
        evacuating: SLAB.evacuating.load(Relaxed),
        moved: MOVED.load(Relaxed),
    }
}

/// Ticks of [`maintain`] an evacuation may take before it is given up
/// (its last chunks are cached by an idle thread, or belong to entries the
/// caller cannot move). Only where all of a unit is being emptied: a span
/// alone is given up once its entries have moved, as what is free of it then
/// serves as well with the few chunks that stay.
const EVAC_TICKS: u64 = 16;
/// Ticks before a unit with a span that could not be emptied is tried again.
/// Such units hold the least, and would be the first to be picked each time.
const REST_TICKS: u64 = 64;
/// Ticks the pool may stay over what units are emptied for before its
/// free pages are given back without waiting for that: long enough for an
/// emptying to have been given up (twice [`EVAC_TICKS`]) and tried again.
const STUCK_TICKS: u64 = 4 * EVAC_TICKS;
/// Ticks without a [`join`]ed huge page being split before more are made.
#[cfg(all(target_os = "linux", not(miri)))]
const JOIN_AFTER: u64 = EVAC_TICKS;
/// Bytes of live chunks set moving between one [`maintain`] or [`trim`] and
/// the next, at most.
const MOVE_PER_TICK: usize = 16 << 20;
/// The share of what is resident that may be live in evacuating spans at a
/// time (1/64, and a unit at least). An entry that moves takes up two chunks
/// until its old one is freed, and the free chunks of an evacuating span are
/// nobody's: with a few spans at a time the entries move into the holes of
/// the others, and what those spans held is there for the next few. All at
/// once, they left no holes to move into, and the copies took new memory.
const MOVING_SHARE: usize = 64;
/// Free chunks in the classes' lists are left alone up to this share of
/// what is resident (1/64 under pressure, 1/8 otherwise), and evacuation
/// brings them down to half of it.
const FREE_SHARE: usize = 64;
const FREE_SHARE_IDLE: usize = 8;
/// A span is evacuated for its free chunks only if they come to at least
/// this share of the bytes that have to move (1/16).
const MIN_GAIN: usize = 16;
/// [`clear`] has a unit's entries moved for its free chunks only if those come
/// to at least this share of the bytes that have to move (1/2).
const CLEAR_GAIN: usize = 2;
/// A span being evacuated.
struct Evacuation {
    span: usize,
    /// The [`maintain`] tick it started at.
    since: u64,
    /// The entries in it have been moved out since, but for those held.
    tried: bool,
}

/// The spans evacuating. Held by [`maintain`] and by [`with_evacuating`] for
/// all of their work, so that no span is given back while its chunks are
/// being looked at.
struct Evacuations {
    spans: Vec<Evacuation>,
    tick: u64,
    /// Bytes that may still be set moving before the next [`maintain`].
    left: usize,
    /// The classes' lists are being brought down to what is left alone.
    trimming: bool,
    /// The tick since which the pool has held more than units are emptied
    /// for, or 0.
    pool_over_since: u64,
    /// The tick a [`join`]ed huge page was last split at.
    parted: u64,
}

static EVACUATIONS: Mutex<Evacuations> = Mutex::new(Evacuations {
    spans: Vec::new(),
    tick: 0,
    left: 0,
    trimming: false,
    pool_over_since: 0,
    parted: 0,
});

/// The spans made usable so far.
fn all_spans() -> std::ops::Range<usize> {
    0..PAGES.lock().next >> SPAN_SHIFT
}

/// The spans of the unit at `at`.
fn spans_of(at: usize) -> std::ops::Range<usize> {
    let first = span_of(at);
    first..first + (unit() >> SPAN_SHIFT)
}

/// Put `spans` under evacuation. Once the lock has been held with the flags
/// up, no chunk is carved in them, so their chunks can be listed.
fn stop_carving(spans: &[usize]) {
    for &s in spans {
        span(s).evac.store(true, Relaxed);
    }
    SLAB.evacuating.fetch_add(spans.len(), Relaxed);
    let mut pages = PAGES.lock();
    for &s in spans {
        pages.relist_span(s);
    }
}

/// Chunks of a list that are looked at before its lock is let go of. A list has
/// millions after a mass delete, and each write of its size may need it.
const WALK: usize = 4 << 10;

/// Start evacuating `spans`: nothing more is carved in them, and their
/// free chunks leave their lists. All at once, so that each list is walked
/// once however many spans there are.
fn evacuate(spans: &[usize]) {
    if spans.is_empty() {
        return;
    }
    stop_carving(spans);
    SLAB.begun.fetch_add(1, Relaxed);
    for class in classes_in(spans.iter().copied()) {
        let size = class_size(class);
        // From the top down: what fills the place of one that leaves, and what
        // comes and goes while the list is not locked, is above `at` and has
        // been looked at, or came since the flags are up.
        let mut at = usize::MAX;
        while at > 0 {
            let mut list = CENTRAL[class].lock();
            let Class { free, parked } = &mut *list;
            at = at.min(free.len());
            let from = at.saturating_sub(WALK);
            let had = parked.len();
            for i in (from..at).rev() {
                if in_evacuating(free[i]) {
                    parked.push(free.swap_remove(i));
                }
            }
            listed(size).fetch_sub((parked.len() - had) * size, Relaxed);
            if from == 0 && class >= MAGAZINES {
                trim_list(free, LARGE_LIST_ROOM);
            }
            at = from;
            // Or this would have it again before one that waits wakes up.
            MutexGuard::unlock_fair(list);
        }
    }
}

/// Take the parked chunks of `class` that `stays` does not want off their list,
/// which is not locked for as long as it is long. Only one may do this at a
/// time: whoever holds [`EVACUATIONS`].
fn unpark(class: usize, mut stays: impl FnMut(usize) -> bool) {
    let mut parked = std::mem::take(&mut CENTRAL[class].lock().parked);
    parked.retain(|&p| stays(p));
    trim_list(&mut parked, LARGE_LIST_ROOM);
    let mut c = CENTRAL[class].lock();
    parked.append(&mut c.parked);
    c.parked = parked;
}

/// Whether every chunk of evacuating span `s` is back, parked.
fn emptied(s: usize) -> bool {
    span(s).free.load(Relaxed) == span(s).carved.load(Relaxed)
}

/// Bytes of the chunks of span `s` that are not back.
fn live_in(s: usize) -> usize {
    let (carved, free) = (&span(s).carved, &span(s).free);
    carved.load(Relaxed).saturating_sub(free.load(Relaxed)) as usize
}

/// Give the chunks of the evacuating `spans`, all parked, back to the
/// pool: a span at a time, since a write that has to carve waits meanwhile.
fn release(spans: &[usize]) {
    if spans.is_empty() {
        return;
    }
    let mut leaving = spans.to_vec();
    leaving.sort_unstable();
    // `consolidate`, which has the pool locked, may have a list in its hands
    // that `evacuate` did not get to see. What it finds of these spans is
    // parked once it is done, and it finds no more.
    drop(PAGES.lock());
    for class in classes_in(spans.iter().copied()) {
        unpark(class, |p| leaving.binary_search(&span_of(p)).is_err());
    }
    for &s in spans {
        // Nobody has a chunk of the span any more, and none is carved in it.
        let runs = runs_in(s);
        let mut pages = PAGES.lock();
        span(s).free.store(0, Relaxed);
        span(s).evac.store(false, Relaxed);
        SLAB.evacuating.fetch_sub(1, Relaxed);
        pages.uncarve_span(s, &runs);
        pages.relist_span(s);
    }
}

/// Chunks that go to the pool in one hold of its lock: some 20 us.
const GIVE_UP_CHUNK: usize = 64;

/// Stop evacuating span `s`, though not every chunk of it is back: an entry
/// in it is held, or a thread has a chunk cached. The parked ones are no
/// longer, and go to the pool: back on their lists they would make the span the
/// first to be evacuated again, all of it but those few chunks parked for good.
fn give_up(s: usize) {
    // While nothing is carved in it: the class of a chunk that has just been
    // may not be there to be read yet.
    let classes = classes_in([s]);
    span(s).evac.store(false, Relaxed);
    SLAB.evacuating.fetch_sub(1, Relaxed);
    for class in classes {
        let mut ours = Vec::new();
        unpark(class, |p| {
            let stays = span_of(p) != s;
            if !stays {
                ours.push(p);
            }
            stays
        });
        let size = class_size(class);
        for ours in ours.chunks(GIVE_UP_CHUNK) {
            let mut pages = PAGES.lock();
            for &p in ours {
                pages.uncarve(p, size);
            }
            let bytes = ours.len() * size;
            span(s).free.fetch_sub(bytes as u32, Relaxed);
        }
    }
    PAGES.lock().relist_span(s);
}

/// Give back to the pool the evacuating spans whose chunks are all free
/// by now, without waiting for the next [`maintain`], and start on the next.
/// Returns whether there is a next.
pub(crate) fn settle() -> bool {
    if SLAB.evacuating.load(Relaxed) == 0 {
        return false;
    }
    let Some(mut ev) = EVACUATIONS.try_lock() else {
        return false;
    };
    let done: Vec<usize> = ev
        .spans
        .iter()
        .map(|e| e.span)
        .filter(|&s| emptied(s))
        .collect();
    if done.is_empty() {
        return false;
    }
    ev.spans.retain(|e| !done.contains(&e.span));
    release(&done);
    // A unit that was being emptied may be free now.
    PAGES.lock().cool();
    let before = ev.spans.len();
    pick(&mut ev);
    ev.spans.len() > before
}

/// Hand `f` the chunks of the evacuating spans that an entry may live in,
/// for the cache to move those entries out. No span is given back to the
/// pool while `f` runs.
pub(crate) fn with_evacuating<R>(f: impl FnOnce(&[usize]) -> R) -> R {
    if SLAB.evacuating.load(Relaxed) == 0 {
        return f(&[]);
    }
    let mut ev = EVACUATIONS.lock();
    let mut chunks = Vec::new();
    for e in &ev.spans {
        each_chunk_in(e.span, |p| {
            if in_use(p) {
                chunks.push(p);
            }
        });
    }
    let r = f(&chunks);
    for e in &mut ev.spans {
        e.tried = true;
    }
    r
}

/// Lists with room for up to this many chunks (4 KiB) keep it. There are two for
/// each class with a magazine, and values of all lengths use them all.
const LIST_ROOM: usize = 512;
/// And for the classes without one, which are thirty times as many. A list there
/// is little next to its chunks, but the next length's has them, not the room.
const LARGE_LIST_ROOM: usize = 32;

/// Give up most of the room of a list that is nearly empty: once every entry of
/// a size has gone, it has had up to a share of the capacity (8 bytes a chunk)
/// in it.
fn trim_list(v: &mut Vec<usize>, room: usize) {
    if v.capacity() > room && v.len() < v.capacity() / 8 {
        v.shrink_to((2 * v.len()).max(room));
    }
}

/// [`trim_list`] those of all classes. Of the ones without a magazine, those that
/// had chunks when last looked at or since: entries may have taken them all. (Their
/// parked chunks only leave by [`unpark`], which does it.)
fn trim_lists() {
    for list in &CENTRAL[..MAGAZINES] {
        let Class { free, parked } = &mut *list.lock();
        trim_list(free, LIST_ROOM);
        trim_list(parked, LIST_ROOM);
    }
    for (w, word) in LISTED.iter().enumerate() {
        for i in bits(word.load(Relaxed)) {
            let free = &mut CENTRAL[w * 64 + i].lock().free;
            trim_list(free, LARGE_LIST_ROOM);
            // It is set with the list locked.
            if free.is_empty() {
                word.fetch_and(!(1 << i), Relaxed);
            }
        }
    }
}

/// Bytes in chunks, as a write that has to carve one finds them.
#[cfg(test)]
pub(crate) fn carved_with_the_pool() -> usize {
    let _pages = PAGES.lock();
    COUNTS.carved.load(Relaxed)
}

/// Every quarter of a second or so. Give back to the pool the spans whose
/// chunks are all free, and the units wholly free to the kernel; and
/// start evacuating others ([`pick`]). `pressure`: the cache is full, so what
/// the slab holds idle is taken from its entries.
pub fn maintain(pressure: bool) {
    let Some(mut ev) = EVACUATIONS.try_lock() else {
        return;
    };
    ev.tick += 1;
    PRESSURE.store(pressure, Relaxed);
    ev.left = MOVE_PER_TICK;
    let tick = ev.tick;
    // Finished, and stuck, evacuations.
    let mut done = Vec::new();
    ev.spans.retain(|e| {
        if emptied(e.span) {
            done.push(e.span);
            false
        } else if e.tried && !in_draining(e.span) || tick - e.since > EVAC_TICKS {
            give_up(e.span);
            let until = (tick + REST_TICKS) as u32;
            span(e.span).rests.store(until, Relaxed);
            false
        } else {
            true
        }
    });
    release(&done);
    trim_lists();
    // Spans whose chunks are all free are given back at once, unless a chunk
    // of one was taken meanwhile: then that one moves.
    let idle: Vec<usize> = all_spans()
        .filter(|&s| span(s).free.load(Relaxed) != 0 && !in_flight(s) && emptied(s))
        .collect();
    evacuate(&idle);
    let (idle, taken): (Vec<usize>, Vec<usize>) = idle.into_iter().partition(|&s| emptied(s));
    release(&idle);
    ev.start(taken);
    let mut pages = PAGES.lock();
    // What the large classes hold free in plenty goes back to the pool, so
    // that units nothing lives in show as free.
    if FREE_LARGE.load(Relaxed) > unit() {
        pages.consolidate();
    }
    pages.cool();
    // Emptying units is what brings the pool down. Where that has been
    // tried for long enough to have been given up and started again (an
    // entry somebody holds cannot be moved, and one is enough to keep a
    // unit), the free pages go back as they are: otherwise a cache that
    // has shrunk keeps every unit such an entry is in, resident and empty.
    let allowed = pool_allowed();
    let settled = pool() <= allowed;
    if settled {
        ev.pool_over_since = 0;
    } else if ev.pool_over_since == 0 {
        ev.pool_over_since = tick;
    } else if tick - ev.pool_over_since > STUCK_TICKS {
        #[cfg(all(target_os = "linux", not(miri)))]
        pages.shed(pool() - allowed, true);
    }
    pages.give_up_drains(tick);
    if std::mem::take(&mut pages.parted) {
        ev.parted = tick;
    }
    drop(pages);
    pick(&mut ev);
    // Not while units are on their way back to the kernel, or were until just
    // now, which would split the page again: with lengths that drift, every
    // page made was split within a second, for a tenth of the CPU's time.
    #[cfg(all(target_os = "linux", not(miri)))]
    if settled && ev.spans.is_empty() && tick - ev.parted >= JOIN_AFTER {
        join(&mut ev);
    }
}

/// Whether the unit span `s` is in is being emptied.
fn in_draining(s: usize) -> bool {
    unit_head(span_base(s)).drain.load(Relaxed)
}

/// Whether span `s` could not be emptied a short while before `tick`.
fn resting(s: usize, tick: u64) -> bool {
    u64::from(span(s).rests.load(Relaxed)) > tick
}

/// Whether span `s` is being evacuated.
fn in_flight(s: usize) -> bool {
    span(s).evac.load(Relaxed)
}

impl Evacuations {
    /// Count `spans`, just put under [`evacuate`], as evacuating.
    fn start(&mut self, spans: Vec<usize>) {
        for s in spans {
            // A span nothing lives in is work too: whoever goes on until
            // there is none left would never be done while others make more.
            self.left = self.left.saturating_sub(live_in(s).max(SPAN / 16));
            self.spans.push(Evacuation {
                span: s,
                since: self.tick,
                tried: false,
            });
        }
    }

    /// Evacuate those of `spans`, of units being emptied, that hold chunks and
    /// are not evacuating yet.
    fn evacuate_drained(&mut self, mut spans: Vec<usize>) {
        spans.retain(|&s| span(s).carved.load(Relaxed) != 0 && !in_flight(s));
        evacuate(&spans);
        self.start(spans);
    }
}

/// Set by [`maintain`]: the cache is full.
static PRESSURE: AtomicBool = AtomicBool::new(false);

/// How much may lie free in the classes' lists, with `resident` bytes in the
/// arena: less once the cache is full, or the arena as large as it may be.
fn idle_allowed(resident: usize) -> usize {
    let full = PRESSURE.load(Relaxed) || resident >= SLAB.limit.load(Relaxed) / 8 * 7;
    resident / if full { FREE_SHARE } else { FREE_SHARE_IDLE }
}

/// What the pool may hold before units are emptied to bring it down: a unit
/// and 1/128 of what is resident.
fn pool_allowed() -> usize {
    unit() + COUNTS.mapped.load(Relaxed) / 128
}

/// The background thread has been asked to [`trim`].
static TRIM_DUE: AtomicBool = AtomicBool::new(false);

/// Have the calling thread woken (as by `unpark`) when a [`trim`] is due.
pub(crate) fn keep_awake() {
    PAGES.lock().keeper = Some(std::thread::current());
}

/// Whether [`trim`] should be called without waiting for [`maintain`].
#[inline]
pub(crate) fn trim_due() -> bool {
    TRIM_DUE.load(Relaxed)
}

/// Bring the classes' lists down now: start on what [`maintain`] would.
pub(crate) fn trim() {
    TRIM_DUE.store(false, Relaxed);
    let Some(mut ev) = EVACUATIONS.try_lock() else {
        return;
    };
    ev.left = MOVE_PER_TICK;
    pick(&mut ev);
}

/// Give memory that is free back to the kernel now, whatever that costs those
/// who will want it again: units that are wholly free, and the pages of the
/// pool's other extents, until about `want` bytes have gone. Returns how many
/// did.
pub(crate) fn give_back(want: usize) -> usize {
    let before = held();
    let mut pages = PAGES.lock();
    pages.consolidate();
    pages.cool();
    let gone = before.saturating_sub(held());
    #[cfg(all(target_os = "linux", not(miri)))]
    if gone < want {
        pages.shed(want - gone, false);
    }
    before.saturating_sub(held())
}

/// Have whole units emptied until about `want` bytes will come free, those
/// first that have the least living in them for what that gains, and return how
/// much it will be. What lives in them is moved into free chunks elsewhere, at
/// most `most` bytes of it: a copy may need memory that is not resident yet,
/// before the original's is back. That gains what is free in these units, and
/// is only done where it is a good part of them ([`CLEAR_GAIN`]). With `evict`
/// the cache lets go of what nobody reads in them instead while it is over its
/// budget, and of everything once `most` have moved ([`may_move`]), and all of
/// it counts.
///
/// The caller goes on with moving, and then [`finish`]es. Unlike [`maintain`]
/// and [`trim`], this waits for whoever is at it already, and takes as many
/// units at once as it needs.
pub(crate) fn clear(want: usize, evict: bool, most: usize) -> usize {
    let mut ev = EVACUATIONS.lock();
    MOVES.store(most, Relaxed);
    let (gain, spans) = PAGES.lock().empty(ev.tick, want, evict, most);
    ev.evacuate_drained(spans);
    gain
}

/// Whether an entry of `size` bytes in an evacuating span may move. It always
/// may unless [room is being made](clear). Then it has to go if it is `cold`, one
/// nobody reads, and its shard is `over` its budget; or if there is no memory
/// for a copy.
pub(crate) fn may_move(size: usize, cold: bool, over: bool) -> bool {
    if MOVES.load(Relaxed) == usize::MAX {
        return true;
    }
    if cold && over {
        return false;
    }
    MOVES
        .try_update(Relaxed, Relaxed, |left| match left {
            usize::MAX => Some(left),
            _ => left.checked_sub(size),
        })
        .is_ok()
}

/// Be done with the spans that are evacuating, for whoever cannot wait until
/// the last of their chunks are back: another thread may have those cached, or
/// an answer that is being sent may hold them. What is free of these spans goes
/// to the pool, for chunks of any class or [the kernel](give_back), and the
/// rest stays in use.
pub(crate) fn finish() {
    let mut ev = EVACUATIONS.lock();
    MOVES.store(usize::MAX, Relaxed);
    let spans: Vec<usize> = ev.spans.drain(..).map(|e| e.span).collect();
    let (done, stuck): (Vec<usize>, Vec<usize>) = spans.into_iter().partition(|&s| emptied(s));
    release(&done);
    stuck.into_iter().for_each(give_up);
    let mut pages = PAGES.lock();
    pages.cool();
    pages.give_up_drains(u64::MAX);
}

/// Start evacuating, a few at a time ([`MOVING_SHARE`]), the spans with the
/// most free chunks for what has to move, while the classes' lists hold more
/// than 1/[`FREE_SHARE`] of what is resident under pressure and
/// 1/[`FREE_SHARE_IDLE`] otherwise; and the emptiest units, while the pool
/// holds more than a unit and 1/128 of what is resident.
fn pick(ev: &mut Evacuations) {
    let resident = COUNTS.mapped.load(Relaxed);
    // What still is: a chunk that a thread at rest has cached, or that
    // somebody holds, keeps its span here for a while, and is all of it that
    // counts, or the other spans would wait as long.
    let moving: usize = ev.spans.iter().map(|e| live_in(e.span)).sum();
    let mut room = (resident / MOVING_SHARE)
        .max(unit())
        .saturating_sub(moving)
        .min(ev.left);
    let (allowed, listed) = (idle_allowed(resident), FREE.load(Relaxed));
    ev.trimming = listed > if ev.trimming { allowed / 2 } else { allowed };
    if ev.trimming && room > 0 {
        // (free, live, span) of those with free chunks.
        let mut sparse: Vec<(usize, usize, usize)> = all_spans()
            .filter(|&s| !in_flight(s))
            .map(|s| {
                let m = span(s);
                let (carved, free) = (m.carved.load(Relaxed), m.free.load(Relaxed));
                (free as usize, carved.saturating_sub(free) as usize, s)
            })
            .filter(|&(free, live, _)| free != 0 && free * MIN_GAIN >= live)
            .collect();
        // Most gained per byte moved first.
        sparse.sort_unstable_by(|a, b| (b.0 * a.1).cmp(&(a.0 * b.1)));
        let mut excess = listed - allowed / 2;
        let mut starting = Vec::new();
        for (free, live, s) in sparse {
            if excess == 0 || live > room || starting.len() * (SPAN / 16) > ev.left {
                break;
            }
            starting.push(s);
            room -= live;
            excess = excess.saturating_sub(free);
        }
        evacuate(&starting);
        ev.start(starting);
    }
    let drained = PAGES.lock().drain(ev.tick, room);
    ev.evacuate_drained(drained);
}

impl Pages {
    /// Give up the drains that have not finished in a while.
    fn give_up_drains(&mut self, tick: u64) {
        let mut given_up = Vec::new();
        self.draining.retain(|&(h, since)| {
            let on = tick.saturating_sub(since) <= 2 * EVAC_TICKS
                && !spans_of(h).any(|s| resting(s, tick));
            if !on {
                unit_head(h).drain.store(false, Relaxed);
                given_up.push(h);
            }
            on
        });
        for h in given_up {
            self.relist(h, h + unit());
        }
    }

    /// The resident units that are not draining.
    fn open_units(&self) -> impl Iterator<Item = usize> + '_ {
        let base = SLAB.base.load(Relaxed);
        (base..base + self.next)
            .step_by(unit())
            .filter(|h| !self.cold.contains(h) && !unit_head(*h).drain.load(Relaxed))
    }

    /// Carve nothing more in the unit at `h`; returns its spans, for the
    /// caller to evacuate.
    fn start_drain(&mut self, h: usize, tick: u64) -> std::ops::Range<usize> {
        unit_head(h).drain.store(true, Relaxed);
        self.draining.push((h, tick));
        self.relist(h, h + unit());
        spans_of(h)
    }

    /// Pick the units [`clear`] has emptied, and carve nothing more in them.
    /// Returns what that gains, and their spans.
    fn empty(&mut self, tick: u64, want: usize, evict: bool, most: usize) -> (usize, Vec<usize>) {
        // (gain, live, unit)
        let mut units: Vec<(usize, usize, usize)> = self
            .open_units()
            .map(|h| {
                let (live, free) = spans_of(h).fold((0, 0), |(live, free), s| {
                    let f = span(s).free.load(Relaxed) as usize;
                    (live + live_in(s), free + f)
                });
                // Not what the pool has of it: that is free as it is, and it
                // would be the unit filled last that is emptied into the next.
                (free + if evict { live } else { 0 }, live, h)
            })
            .filter(|&(gain, live, _)| gain != 0 && gain * CLEAR_GAIN >= live)
            .collect();
        units.sort_unstable_by(|a, b| (a.1 * b.0).cmp(&(b.1 * a.0)));
        let (mut gained, mut moving, mut spans) = (0, 0, Vec::new());
        for (gain, live, h) in units {
            moving += live;
            if gained >= want || (!evict && moving > most) {
                break;
            }
            gained += gain;
            spans.extend(self.start_drain(h, tick));
        }
        (gained, spans)
    }

    /// Pick units to empty when the pool holds more than a unit
    /// and 1/128 of what is resident: the least used first, while their
    /// chunks come to at most `budget` bytes and fit what the others have
    /// free. Nothing more is carved in them; returns their spans, for the
    /// caller to evacuate.
    ///
    /// What the pool has in units that are being emptied already does not
    /// count: it is going, unless something keeps it, and nothing can move
    /// there. With it counted, one entry next to a few such units went from one
    /// new unit to the next, a thousand times in a row, each time emptying the
    /// last.
    fn drain(&mut self, tick: u64, budget: usize) -> Vec<usize> {
        let allowed = pool_allowed();
        if pool() <= allowed {
            return Vec::new();
        }
        // (chunk bytes, unit)
        let mut units: Vec<(usize, usize)> = self
            .open_units()
            .filter(|&h| !spans_of(h).any(|s| resting(s, tick)))
            .map(|h| {
                let carved = |s| span(s).carved.load(Relaxed) as usize;
                (spans_of(h).map(carved).sum(), h)
            })
            .collect();
        units.sort_unstable();
        let mut open: usize = units.iter().map(|&(used, _)| unit() - used).sum();
        let mut want = open.min(pool()).saturating_sub(allowed).div_ceil(unit());
        let (mut moving, mut spans) = (0, Vec::new());
        for (used, h) in units {
            moving += used;
            open -= unit() - used;
            if want == 0 || moving > budget || moving > open {
                break;
            }
            want -= 1;
            spans.extend(self.start_drain(h, tick));
        }
        spans
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every size maps to the class whose chunk is that size rounded up to
    /// [`STEP`].
    #[test]
    fn classes_cover_all_sizes() {
        for size in 1..=MAX_SLAB {
            let c = class_of(size).expect("in range");
            let s = class_size(c);
            assert!(
                s >= size && s - size.max(MIN_CHUNK) < STEP,
                "class of {size}: {s}"
            );
            assert_eq!(s % STEP, 0);
            assert_eq!(class_of(s), Some(c), "a class serves its own size");
        }
        assert_eq!(class_size(0), STEP);
        assert_eq!(class_size(CLASSES - 1), MAX_SLAB);
        assert_eq!(class_of(MAX_SLAB + 1), None);
    }

    /// Put the marks the slab reads from a chunk back as it wants them in
    /// a free one, after a test wrote over them.
    fn unmark(p: NonNull<u8>, class: u16) {
        // SAFETY: the chunk is the caller's, and at least `STEP` bytes.
        unsafe {
            (*(p.as_ptr().add(RC_AT) as *const AtomicU32)).store(0, Relaxed);
            (*(p.as_ptr().add(CLASS_AT) as *const AtomicU16)).store(class, Relaxed);
        }
    }

    #[test]
    fn chunks_are_aligned_distinct_and_writable() {
        let mut held = Vec::new();
        for size in [1, 64, 65, 240, 1024, 1088, 2049, 4160, 40_000, MAX_SLAB] {
            for _ in 0..10 {
                let (p, c) = alloc(size).expect("slab size");
                assert_eq!(p.as_ptr() as usize % STEP, 0);
                assert!(class_size(c as usize) >= size);
                let over = class_size(c as usize) - class_size(class_of(size).unwrap());
                assert!(over <= slack(size), "{over} bytes over {size}");
                assert_eq!(class_at(p.as_ptr() as usize), c as usize);
                assert!(!in_use(p.as_ptr() as usize));
                // SAFETY: the chunk is at least `size` writable bytes.
                unsafe { std::ptr::write_bytes(p.as_ptr(), 0xAB, size) };
                held.push((p, c));
            }
        }
        let mut ranges: Vec<(usize, usize)> = held
            .iter()
            .map(|(p, c)| (p.as_ptr() as usize, class_size(*c as usize)))
            .collect();
        ranges.sort_unstable();
        for w in ranges.windows(2) {
            assert!(w[0].0 + w[0].1 <= w[1].0, "live chunks never overlap");
        }
        for (p, c) in held {
            unmark(p, c);
            free(p, c);
        }
    }

    /// The reservation and what describes it take no writable memory before
    /// it is used, which a system may give a process little of (`ulimit -d`,
    /// `vm.overcommit_memory=2`).
    #[cfg(all(target_os = "linux", not(miri)))]
    #[test]
    fn works_with_little_writable_memory() {
        use std::os::unix::process::CommandExt;
        let name = "slab::tests::chunks_are_aligned_distinct_and_writable";
        let mut test = std::process::Command::new(std::env::current_exe().unwrap());
        test.args(["--exact", name, "--test-threads=1"]);
        let limit = libc::rlimit {
            rlim_cur: 1 << 30,
            rlim_max: 1 << 30,
        };
        // SAFETY: only makes a system call.
        unsafe {
            test.pre_exec(move || {
                libc::setrlimit(libc::RLIMIT_DATA, &limit);
                Ok(())
            });
        }
        let out = test.output().unwrap();
        assert!(out.status.success(), "{out:?}");
    }

    /// `maintain` looks at the spans' counts while others change them.
    #[test]
    fn maintain_takes_counts_that_do_not_match() {
        let stop = AtomicBool::new(false);
        let done = std::thread::scope(|sc| {
            for t in 0..3 {
                let stop = &stop;
                sc.spawn(move || {
                    let mut seed = t;
                    let mut next = move || {
                        seed = (seed * 6_364_136_223_846_793_005_u128 + 1) & u128::from(u64::MAX);
                        (seed >> 33) as usize
                    };
                    let mut held = Vec::new();
                    while !stop.load(Relaxed) {
                        held.push(alloc(2100 + next() % 50_000).unwrap());
                        if held.len() > 20 {
                            let (p, c) = held.swap_remove(next() % held.len());
                            free(p, c);
                        }
                    }
                    for (p, c) in held {
                        free(p, c);
                    }
                });
            }
            let start = std::time::Instant::now();
            let done = std::panic::catch_unwind(|| {
                while start.elapsed().as_secs() < 2 {
                    maintain(true);
                }
            });
            stop.store(true, Relaxed);
            done
        });
        assert!(done.is_ok());
    }

    /// Chunks are carved in a span again as soon as it is not evacuating any
    /// more: whoever gives it up is not to look at the new ones, whose starts
    /// an ARM CPU may show before their classes. `-Zmiri-many-seeds
    /// -Zmiri-ignore-leaks` finds it where it does. (Beside other tests, the
    /// span would have chunks that they wrote over the classes of.)
    #[test]
    #[cfg_attr(not(miri), ignore = "only Miri sees what an ARM CPU may")]
    fn a_span_given_up_can_be_carved_at_once() {
        let _quiet = EVACUATIONS.lock();
        for _ in 0..4 {
            // The last two well into the span: it takes a while to get there.
            let sizes = [64_000, 64_000, 64_000, 8000, 40_000];
            let chunks = sizes.map(|size| take(class_of(size).unwrap()));
            let [kept @ .., goes, went] = chunks;
            let s = span_of(goes.0);
            let p = NonNull::new(went.0 as *mut u8).unwrap();
            // SAFETY: the chunk is ours, and at least that long.
            unsafe { std::ptr::write_bytes(p.as_ptr(), 0xff, 40_000) };
            unmark(p, went.1 as u16);
            put_back(went.0, went.1);
            PAGES.lock().consolidate();
            evacuate(&[s]);
            let carved = std::thread::scope(|sc| {
                let carved = sc.spawn(|| {
                    while in_flight(s) {
                        std::thread::yield_now();
                    }
                    put_back(goes.0, goes.1);
                    let mut pages = PAGES.lock();
                    pages.consolidate();
                    let mut carved = Vec::new();
                    pages.carve(class_of(2000).unwrap(), 20, |p| carved.push(p));
                    carved
                });
                give_up(s);
                carved.join().unwrap()
            });
            for p in carved {
                put_back(p, class_of(2000).unwrap());
            }
            for (p, class) in kept {
                put_back(p, class);
            }
        }
    }

    /// A class whose chunks have all gone, to entries or back to the pool, does
    /// not keep the lists they were on, whether it has a magazine or not, nor
    /// does the next one it is swapped with.
    #[test]
    fn emptied_lists_give_up_their_room() {
        let all = |size| -> Vec<_> { (0..20 * LIST_ROOM).map(|_| alloc(size).unwrap()).collect() };
        let free_all = |held| {
            for (p, c) in held {
                free(p, c);
            }
            flush_thread_cache();
        };
        for size in [112, 3056, 3072] {
            let class = class_of(size).unwrap();
            // Other tests' chunks can keep a span or two, and one of them calls
            // `maintain` all the time, which makes this one's calls do nothing.
            let trimmed = |by: &str| {
                let start = std::time::Instant::now();
                loop {
                    maintain(true);
                    let spare = PAGES.lock().scratch.capacity();
                    let list = CENTRAL[class].lock();
                    let room = list.free.capacity().max(list.parked.capacity());
                    drop(list);
                    let room = room.max(spare);
                    if room <= 4 * LIST_ROOM {
                        break;
                    }
                    let long = start.elapsed().as_secs();
                    assert!(long < 20, "{size} bytes, {by}: room for {room} chunks");
                    std::thread::yield_now();
                }
            };
            free_all(all(size));
            let held = all(size);
            trimmed("taken");
            free_all(held);
            trimmed("freed");
        }
    }

    /// Chunks freed on other threads are reusable everywhere afterwards;
    /// exiting threads drain their magazines back to the shared lists.
    #[test]
    fn cross_thread_churn() {
        let (tx, rx) = std::sync::mpsc::sync_channel::<(usize, u16)>(64);
        let freer = std::thread::spawn(move || {
            for (addr, class) in rx {
                // SAFETY: forwarded straight from `alloc` on the other thread.
                free(unsafe { NonNull::new_unchecked(addr as *mut u8) }, class);
            }
        });
        for round in 0..1000 {
            let size = 64 + (round % 32) * 40;
            let (p, c) = alloc(size).unwrap();
            // SAFETY: the chunk is at least `size` bytes; the bytes written
            // are past the marks the slab reads.
            unsafe { std::ptr::write_bytes(p.as_ptr().add(32), round as u8, size - 32) };
            tx.send((p.as_ptr() as usize, c)).unwrap();
        }
        drop(tx);
        freer.join().unwrap();
        let (p, c) = alloc(128).unwrap();
        free(p, c);
    }

    /// A thread keeps the chunks above `MAGAZINE_MAX` it frees for its
    /// next allocations, newest first, and serves a size from a kept chunk
    /// up to `slack` longer; within its bounds, and the older half goes
    /// back to the lists when they are reached.
    #[test]
    fn large_chunks_are_kept_for_the_thread() {
        let limit = 64 << 10;
        let mut kept = Kept::new();
        let class = class_of(8000).unwrap();
        let held: Vec<(usize, usize)> = (0..4).map(|_| take(class)).collect();
        for &(p, c) in &held {
            kept.keep(p, c, limit);
        }
        assert_eq!(kept.chunks.len(), 4);
        // The newest of the size is taken first. (`take` may have carved one
        // a little longer, by absorbing a close extent whole, if other tests
        // left one in the pool: the shortest longer one, newest first, then.)
        let newest = *held
            .iter()
            .rev()
            .find(|&&(_, c)| c == class)
            .unwrap_or_else(|| held.iter().rev().min_by_key(|&&(_, c)| c).unwrap());
        assert_eq!(kept.take(class, limit), newest, "the newest is taken first");
        kept.keep(newest.0, newest.1, limit);

        // A chunk a little longer serves when none of the size is kept, and
        // one much longer does not.
        for other in [(8000 + slack(8000)) / STEP - 1, class_of(16_000).unwrap()] {
            let mut k = Kept::new();
            let longer = k.take(other, limit);
            k.keep(longer.0, longer.1, limit);
            // (Carving may have made it longer still.)
            let fits = class_size(longer.1) <= 8000 + slack(8000);
            let got = k.take(class, limit);
            assert_eq!(got == longer, fits);
            if got != longer {
                k.keep(got.0, got.1, limit);
            } else {
                k.keep(longer.0, longer.1, limit);
            }
            k.spill(usize::MAX);
            assert!(k.chunks.is_empty() && k.bytes == 0);
        }

        // The bounds hold however much is freed.
        let more: Vec<(usize, usize)> = (0..40).map(|_| take(class)).collect();
        for &(p, c) in &more {
            kept.keep(p, c, limit);
            assert!(kept.bytes <= limit && kept.chunks.len() <= KEEP_CHUNKS);
            assert_eq!(
                kept.bytes,
                kept.chunks
                    .iter()
                    .map(|&(_, c)| class_size(c as usize))
                    .sum::<usize>()
            );
        }
        kept.spill(usize::MAX);
        assert!(kept.chunks.is_empty() && kept.bytes == 0);
    }

    /// Two refills in a row for one class carve several chunks under one
    /// lock when its list has none, and keep those past the first.
    #[test]
    fn a_class_refilled_twice_carves_ahead() {
        let limit = 64 << 10;
        let mut kept = Kept::new();
        // A size no other test uses, so its list stays empty.
        let class = class_of(9_904).unwrap();
        let first = kept.take(class, limit);
        assert!(kept.chunks.is_empty(), "one refill carves one chunk");
        let second = kept.take(class, limit);
        let ahead = kept.chunks.len();
        assert!(ahead >= 1, "the second carves ahead");
        assert!(kept.bytes <= limit, "{} kept", kept.bytes);
        let mut all = vec![first, second];
        all.extend(kept.chunks.iter().map(|&(p, c)| (p, c as usize)));
        all.sort_unstable();
        for w in all.windows(2) {
            assert!(w[0].0 + class_size(w[0].1) <= w[1].0, "distinct chunks");
        }
        kept.keep(first.0, first.1, limit);
        kept.keep(second.0, second.1, limit);
        kept.spill(usize::MAX);
        assert!(kept.chunks.is_empty() && kept.bytes == 0);
    }

    impl Pages {
        /// The length of the free extent that starts at `a`, if there is
        /// one.
        fn len_at(&self, a: usize) -> Option<usize> {
            let (&end, &len) = self.by_addr.range(a + 1..).next()?;
            (end - len == a).then_some(len)
        }
    }

    /// A pool of its own over one unit that nothing else uses: taken
    /// from the slab's, where it was not resident, so not in its pool. While
    /// the lock it comes with is held, [`maintain`] does nothing: of a unit as
    /// empty as this one it would have it that nothing more is carved there.
    fn private_page() -> (Pages, usize, MutexGuard<'static, Evacuations>) {
        let quiet = EVACUATIONS.lock();
        let mut shared = PAGES.lock();
        if shared.cold.is_empty() {
            shared.map_region();
        }
        let huge = shared.cold.pop_last().unwrap();
        let mut pages = Pages::new();
        pages.insert(huge, unit());
        (pages, huge, quiet)
    }

    /// Undo [`private_page`]: every chunk carved from it must be back.
    fn give_back(mut pages: Pages, huge: usize) {
        assert_eq!(pages.len_at(huge), Some(unit()), "all merged again");
        assert!(pages.by_len.contains(unit(), huge));
        pages.by_addr.clear();
        COUNTS.pool.fetch_sub(unit(), Relaxed);
        PAGES.lock().cold.insert(huge);
    }

    /// Free extents that touch merge.
    #[test]
    fn extents_merge() {
        let (mut pages, huge, _quiet) = private_page();
        let mut out = Vec::new();
        pages.carve(class_of(64).unwrap(), 8, |p| out.push(p));
        assert_eq!(out, (0..8).map(|i| huge + i * 64).collect::<Vec<_>>());
        assert_eq!(pages.len_at(huge + 512), Some(unit() - 512));
        pages.uncarve(out[1], 64);
        pages.uncarve(out[3], 64);
        assert_eq!(pages.len_at(out[1]), Some(64));
        pages.uncarve(out[2], 64);
        assert_eq!(pages.len_at(out[1]), Some(192), "three merge");
        assert!(pages.by_len.contains(192, out[1]));
        for i in [0, 4, 5, 6, 7] {
            pages.uncarve(out[i], 64);
        }
        give_back(pages, huge);
    }

    /// Under pressure the whole pages of free extents go back to the
    /// kernel; the extents stay in the pool, and count as resident again
    /// once they are carved or merged.
    #[cfg(all(target_os = "linux", not(miri)))]
    #[test]
    fn free_extents_shed_their_pages() {
        let (mut pages, huge, _quiet) = private_page();
        let (a, _) = pages.carve_large(4096);
        let (b, _) = pages.carve_large(32 << 10);
        let (c, _) = pages.carve_large(4096);
        // A 32 KiB hole between two chunks, and the rest of the unit.
        pages.uncarve(b, 32 << 10);
        let gone = pages.shed(usize::MAX, false);
        assert!(gone + 2 * super::super::large::page() >= 32 << 10, "{gone}");
        // Of large pages, there may be some in extents that were too short.
        let gone = gone + pages.shed(usize::MAX, true);
        assert_eq!(pages.shed.values().sum::<usize>(), gone, "not twice");
        // Carved again, the hole's pages are the process's again.
        let (d, _) = pages.carve_large(32 << 10);
        assert_eq!(d, b);
        assert!(!pages.shed.contains_key(&b));
        // SAFETY: the chunk is 32 KiB of usable memory, zeroed or not.
        unsafe { std::ptr::write_bytes(d as *mut u8, 7, 32 << 10) };
        for (p, len) in [(a, 4096), (d, 32 << 10), (c, 4096)] {
            pages.uncarve(p, len);
        }
        assert!(pages.shed.is_empty(), "merged extents are counted resident");
        give_back(pages, huge);
    }

    /// A chunk above [`MAGAZINE_MAX`] takes a free extent a little longer
    /// than itself whole, and only its own length of a longer one.
    #[test]
    fn large_chunks_take_a_close_hole_whole() {
        let (mut pages, huge, _quiet) = private_page();
        let (a, ca) = pages.carve_large(4096);
        let (b, cb) = pages.carve_large(8192);
        assert_eq!((a, class_size(ca)), (huge, 4096));
        assert_eq!((b, class_size(cb)), (huge + 4096, 8192));
        // A hole of 4096 bytes between the page's start and `b`.
        pages.uncarve(a, 4096);
        // 96 bytes over, less than a sixteenth: no 96-byte extent is left.
        let (c, cc) = pages.carve_large(4000);
        assert_eq!((c, class_size(cc)), (a, 4096));
        pages.uncarve(c, 4096);
        // Too long to take whole: the rest stays free.
        let (d, cd) = pages.carve_large(3008);
        assert_eq!((d, class_size(cd)), (a, 3008));
        assert_eq!(pages.len_at(a + 3008), Some(1088));
        // Small classes take their own size and nothing over.
        assert_eq!(slack(MAGAZINE_MAX), 0);
        pages.uncarve(d, 3008);
        pages.uncarve(b, 8192);
        give_back(pages, huge);
    }
}
