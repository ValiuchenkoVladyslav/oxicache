//! Process-wide size-class slab for entry allocations.
//!
//! Entries are allocated on one worker thread and freed by the thread that
//! retired them (the writer that replaced, deleted or evicted them, not
//! always the one that allocated them; an exited thread's leftovers go to
//! whichever thread flushes next), so the slab is global: per-class free
//! lists under short mutexes, fronted by unsynchronised per-thread
//! magazines that refill and flush in batches of ~[`BATCH_BYTES`]. Every
//! class size is a multiple of [`STEP`] (32 bytes), so an entry's 32-byte
//! header never straddles a cache line.
//!
//! # Spans
//!
//! A class's chunks are carved from *spans* it owns: runs of 16 KiB units,
//! a power of two of them, sized per class so that a span holds at least 4
//! chunks and wastes at most 1/16 of itself at its end where it can
//! ([`span_order`]). Spans come from one reserved stretch of address
//! space, made usable 8 MiB at a time and advised `MADV_HUGEPAGE` (glibc's
//! heap left the dTLB missing about twice per looked-up key), and are split
//! and merged as buddies. A span no class needs goes back to that pool for
//! any class: memory freed in one size class is not stranded there when the
//! mix of sizes moves on. Memory is never returned to the kernel; it stays
//! in its huge pages.
//!
//! A span is given back only once all its chunks are free. Chunks free up
//! in eviction order, scattered over a class's spans, so [`maintain`] picks
//! the emptiest spans of a class that has more than about a span's worth of
//! free chunks and marks them *evacuating*: their free chunks leave the
//! free list, chunks freed into them are parked, and the cache moves the
//! entries still in them elsewhere ([`evacuating`], and the shard's
//! `relocate`). Once every chunk is back, the span returns to the pool.
//!
//! Sizes above [`MAX_SLAB`] are not served; the caller keeps those on the
//! global allocator.

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU16, AtomicUsize, Ordering::Relaxed};

use parking_lot::Mutex;

/// Largest chunk the slab serves.
pub const MAX_SLAB: usize = 64 << 10;
/// Granularity and alignment of the small classes. 32 rather than 64: at
/// cache-record sizes the half-step of padding saved per entry is ~5 % of
/// memory, and the entry header still sits within one line.
pub const STEP: usize = 32;
/// Sizes up to this are classed in [`STEP`]-byte steps; beyond it,
/// [`PER_DOUBLING`] classes per doubling (at most 1/16 of a chunk is padding,
/// against up to 1/5 for memcached's 1.25 growth factor).
const LINEAR_MAX: usize = 1024;
const LINEAR: usize = LINEAR_MAX / STEP;
const PER_DOUBLING: usize = 16;
const PER_DOUBLING_BITS: usize = PER_DOUBLING.trailing_zeros() as usize;
/// Total classes: 32 linear plus 16 per doubling from 1 KiB to 64 KiB.
pub const CLASSES: usize =
    LINEAR + PER_DOUBLING * (MAX_SLAB.trailing_zeros() - LINEAR_MAX.trailing_zeros()) as usize;
const _: () = assert!(
    CLASSES < u8::MAX as usize,
    "class ids are u8, u8::MAX is reserved"
);
/// A magazine refill or flush moves about this many bytes of chunks (up
/// to 32 chunks), so list-lock traffic amortises over many operations for
/// every class. Small: what the magazines hold is memory no entry uses,
/// up to two batches per class per thread.
const BATCH_BYTES: usize = 16 << 10;

/// The pool's unit: spans are a power of two of these, aligned to their size.
const UNIT_SHIFT: u32 = 14;
const UNIT: usize = 1 << UNIT_SHIFT;
/// Regions are made usable this many units at a time (8 MiB), and are the
/// largest buddy order.
const REGION_ORDER: usize = 9;
const REGION: usize = UNIT << REGION_ORDER;
const HUGE: usize = 2 << 20;
const _: () = assert!(REGION.is_multiple_of(HUGE));
/// The largest span a class takes: 2 MiB.
const MAX_SPAN_ORDER: usize = 7;
/// A span holds at least this many chunks. Few, so that a class holding
/// a handful of entries holds little memory: every class in use has a
/// span partly empty, and with 16 chunks the spans of 64 KiB chunks were
/// 1 MiB and the 128 classes' one span each came to 42 MiB.
const MIN_CHUNKS: usize = 4;
/// A span leaves at most this share of itself unused at its end, where
/// [`MIN_CHUNKS`] and [`MAX_SPAN_ORDER`] allow (1/16, 2 % on average).
const MAX_TAIL: usize = 16;

/// The class serving `size` bytes, or `None` above [`MAX_SLAB`].
#[inline]
pub fn class_of(size: usize) -> Option<usize> {
    debug_assert!(size > 0);
    if size <= LINEAR_MAX {
        return Some(size.div_ceil(STEP) - 1);
    }
    if size > MAX_SLAB {
        return None;
    }
    // For size in (2^k, 2^(k+1)], classes step by 2^k / PER_DOUBLING.
    let k = (usize::BITS - 1 - (size - 1).leading_zeros()) as usize;
    let step = 1 << (k - PER_DOUBLING_BITS);
    let sub = (size - (1 << k)).div_ceil(step);
    Some(LINEAR + PER_DOUBLING * (k - LINEAR_MAX.trailing_zeros() as usize) + sub - 1)
}

/// Chunk size of `class`; always a multiple of [`STEP`].
#[inline]
pub const fn class_size(class: usize) -> usize {
    if class < LINEAR {
        return (class + 1) * STEP;
    }
    let g = class - LINEAR;
    let k = LINEAR_MAX.trailing_zeros() as usize + g / PER_DOUBLING;
    (1 << k) + (g % PER_DOUBLING + 1) * (1 << (k - PER_DOUBLING_BITS))
}

/// The buddy order of `class`'s spans: the smallest that holds
/// [`MIN_CHUNKS`] chunks and leaves at most 1/[`MAX_TAIL`] of the span
/// over at its end, else the one of those that leaves the least, up to
/// [`MAX_SPAN_ORDER`].
const fn span_order(class: usize) -> usize {
    let size = class_size(class);
    let mut best = MAX_SPAN_ORDER;
    let mut best_waste = usize::MAX;
    let mut k = 0;
    while k <= MAX_SPAN_ORDER {
        let span = UNIT << k;
        if span / size >= MIN_CHUNKS {
            let tail = span % size;
            if tail * MAX_TAIL <= span {
                return k;
            }
            // Compare tails as shares of their spans.
            let waste = tail * (UNIT << MAX_SPAN_ORDER) / span;
            if waste < best_waste {
                best = k;
                best_waste = waste;
            }
        }
        k += 1;
    }
    best
}

const SPAN_ORDERS: [u8; CLASSES] = {
    let mut t = [0; CLASSES];
    let mut c = 0;
    while c < CLASSES {
        t[c] = span_order(c) as u8;
        c += 1;
    }
    t
};

#[inline]
fn span_bytes(class: usize) -> usize {
    UNIT << SPAN_ORDERS[class]
}

/// Chunks in one of `class`'s spans.
#[inline]
fn per_span(class: usize) -> usize {
    span_bytes(class) / class_size(class)
}

/// Chunks a magazine moves per refill/flush.
#[inline]
fn batch(class: usize) -> usize {
    (BATCH_BYTES / class_size(class)).clamp(1, 32)
}

/// What the pool knows of one unit. A span's first unit (its head) holds
/// the span's state; the others only how far back the head is.
struct Unit {
    /// [`FREE`], [`USED`] or [`INSIDE`]; changed under [`PAGES`].
    state: AtomicU8,
    /// Buddy order of the span, at a head.
    order: AtomicU8,
    /// Units back to the head, inside a used span.
    off: AtomicU8,
    /// Whether the span is evacuating; changed under its class's lock and
    /// read without it as a hint.
    evac: AtomicBool,
    /// The span's chunks that are in its class's lists (free or parked);
    /// changed under the class's lock.
    free: AtomicU16,
    /// At the first unit of a huge page: whether its memory went back to
    /// the kernel; changed under [`PAGES`].
    cold: AtomicBool,
    /// At the first unit of a huge page: whether its spans are being moved
    /// out so that it can go back to the kernel; new spans avoid it.
    /// Changed under [`PAGES`].
    drain: AtomicBool,
    /// The class owning the span, at a used head.
    class: AtomicU8,
}

const INSIDE: u8 = 0;
const FREE: u8 = 1;
const USED: u8 = 2;

/// The reserved address space's start, and its [`Unit`]s. Set once,
/// under [`PAGES`], before any chunk is handed out.
static BASE: AtomicUsize = AtomicUsize::new(0);
static META: AtomicUsize = AtomicUsize::new(0);

#[inline]
fn meta(unit: usize) -> &'static Unit {
    let m = META.load(Relaxed) as *const Unit;
    debug_assert!(!m.is_null());
    // SAFETY: `unit` lies in the reservation, whose metadata array (zeroed
    // memory, a valid `Unit` each) lives for the rest of the process.
    unsafe { &*m.add(unit) }
}

#[inline]
fn unit_of(p: usize) -> usize {
    (p - BASE.load(Relaxed)) >> UNIT_SHIFT
}

#[inline]
fn addr_of(unit: usize) -> usize {
    BASE.load(Relaxed) + (unit << UNIT_SHIFT)
}

/// The head unit of the span holding chunk `p`.
#[inline]
fn head_of(p: usize) -> usize {
    let u = unit_of(p);
    u - meta(u).off.load(Relaxed) as usize
}

/// The pool of free spans, by order, as head units; and where the next
/// region is made usable.
struct Pages {
    free: [BTreeSet<u32>; REGION_ORDER + 1],
    next: usize,
    units: usize,
    /// Draining huge pages (their first units), each with the tick it
    /// started at.
    draining: Vec<(u32, u64)>,
}

static PAGES: Mutex<Pages> = Mutex::new(Pages {
    free: [const { BTreeSet::new() }; REGION_ORDER + 1],
    next: 0,
    units: 0,
    draining: Vec::new(),
});

/// Buddy order of a huge page.
const HUGE_ORDER: usize = (HUGE / UNIT).trailing_zeros() as usize;

/// Bytes of spans classes hold, and of regions made usable less the huge
/// pages given back to the kernel.
static HELD: AtomicUsize = AtomicUsize::new(0);
static MAPPED: AtomicUsize = AtomicUsize::new(0);
/// Units per huge page.
const HUGE_UNITS: usize = HUGE / UNIT;
/// Spans evacuating now; the fast paths look for evacuating spans only
/// while this is not zero.
static EVACUATING: AtomicUsize = AtomicUsize::new(0);

impl Pages {
    /// A free span of `order`, split from a larger one or a new region.
    /// Lowest addresses first, so that use stays packed.
    fn take(&mut self, order: usize) -> usize {
        // The lowest free span of the smallest order that fits, outside
        // the huge pages being drained; inside them if there is no other.
        let fits = |k: usize, h: u32| {
            k >= HUGE_ORDER
                || !meta(h as usize / HUGE_UNITS * HUGE_UNITS)
                    .drain
                    .load(Relaxed)
        };
        let found = (order..=REGION_ORDER)
            .find_map(|k| self.free[k].iter().find(|&&h| fits(k, h)).map(|&h| (k, h)))
            .or_else(|| (order..=REGION_ORDER).find_map(|k| self.free[k].first().map(|&h| (k, h))));
        let (mut k, head) = match found {
            Some((k, h)) => {
                self.free[k].remove(&h);
                (k, h as usize)
            }
            None => (REGION_ORDER, self.map_region()),
        };
        // Split down, keeping the lower half each time.
        while k > order {
            k -= 1;
            let buddy = head + (1 << k);
            let m = meta(buddy);
            m.state.store(FREE, Relaxed);
            m.order.store(k as u8, Relaxed);
            self.free[k].insert(buddy as u32);
        }
        let m = meta(head);
        m.state.store(USED, Relaxed);
        m.order.store(order as u8, Relaxed);
        // The huge pages under the span are resident again once it is used.
        let first = head / HUGE_UNITS * HUGE_UNITS;
        for hp in (first..head + (1 << order)).step_by(HUGE_UNITS) {
            if meta(hp).cold.swap(false, Relaxed) {
                MAPPED.fetch_add(HUGE, Relaxed);
            }
        }
        head
    }

    /// Give the free spans of a huge page or more back to the kernel, whole
    /// huge pages each, so no huge page in use is split.
    fn cool(&mut self) {
        for k in HUGE_UNITS.trailing_zeros() as usize..=REGION_ORDER {
            for &h in &self.free[k] {
                let h = h as usize;
                for hp in (h..h + (1 << k)).step_by(HUGE_UNITS) {
                    if !meta(hp).cold.load(Relaxed) {
                        decommit(addr_of(hp), HUGE);
                        meta(hp).cold.store(true, Relaxed);
                        meta(hp).drain.store(false, Relaxed);
                        MAPPED.fetch_sub(HUGE, Relaxed);
                    }
                }
            }
        }
    }

    /// Give back the span of `order` at `head`, merging it with its free
    /// buddies.
    fn give(&mut self, mut head: usize, mut order: usize) {
        while order < REGION_ORDER {
            let buddy = head ^ (1 << order);
            let b = meta(buddy);
            if b.state.load(Relaxed) != FREE || b.order.load(Relaxed) as usize != order {
                break;
            }
            self.free[order].remove(&(buddy as u32));
            b.state.store(INSIDE, Relaxed);
            meta(head).state.store(INSIDE, Relaxed);
            head = head.min(buddy);
            order += 1;
        }
        let m = meta(head);
        m.state.store(FREE, Relaxed);
        m.order.store(order as u8, Relaxed);
        self.free[order].insert(head as u32);
    }

    /// The head unit of a fresh region.
    fn map_region(&mut self) -> usize {
        if self.units == 0 {
            let (base, units) = reserve();
            let meta = map_anon(units * std::mem::size_of::<Unit>());
            BASE.store(base, Relaxed);
            META.store(meta.as_ptr() as usize, Relaxed);
            self.units = units;
        }
        let head = self.next;
        assert!(
            head + (1 << REGION_ORDER) <= self.units,
            "the slab's address space is used up"
        );
        self.next += 1 << REGION_ORDER;
        commit(addr_of(head), REGION);
        MAPPED.fetch_add(REGION, Relaxed);
        head
    }
}

/// Reserve address space for the slab: as much as the system lets us of
/// 512 GiB, aligned to [`REGION`]. Only reserved: regions are made usable
/// as they are needed ([`commit`]), and only those count as committed.
fn reserve() -> (usize, usize) {
    #[cfg(all(unix, not(miri)))]
    {
        let mut len: usize = 1 << 39;
        loop {
            // SAFETY: a fresh inaccessible mapping; nothing refers to it.
            let p = unsafe {
                libc::mmap(
                    std::ptr::null_mut(),
                    len + REGION,
                    libc::PROT_NONE,
                    libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                    -1,
                    0,
                )
            };
            if p != libc::MAP_FAILED {
                let base = (p as usize + REGION - 1) & !(REGION - 1);
                return (base, len >> UNIT_SHIFT);
            }
            assert!(len > REGION, "cannot reserve address space for the slab");
            len /= 2;
        }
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
        (p as usize, len >> UNIT_SHIFT)
    }
}

/// Make `len` reserved bytes at `addr` usable, on huge pages if the kernel
/// will.
fn commit(addr: usize, len: usize) {
    #[cfg(all(unix, not(miri)))]
    // SAFETY: the range lies in the slab's reservation and is not in use.
    unsafe {
        if libc::mprotect(
            addr as *mut libc::c_void,
            len,
            libc::PROT_READ | libc::PROT_WRITE,
        ) != 0
        {
            std::alloc::handle_alloc_error(anon_layout(len));
        }
        #[cfg(target_os = "linux")]
        libc::madvise(addr as *mut libc::c_void, len, libc::MADV_HUGEPAGE);
    }
    #[cfg(any(not(unix), miri))]
    let _ = (addr, len);
}

/// Hand `len` bytes at `addr`, free and unused, back to the kernel. They
/// stay mapped, and read as zeros when next touched.
fn decommit(addr: usize, len: usize) {
    #[cfg(all(target_os = "linux", not(miri)))]
    // SAFETY: the range lies in the slab's reservation and holds no chunk
    // in use.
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
    /// Head units of the spans this class holds.
    spans: Vec<u32>,
    /// Evacuating spans, each with the [`maintain`] tick it started at.
    evacuating: Vec<(u32, u64)>,
}

static CENTRAL: [Mutex<Class>; CLASSES] = [const {
    Mutex::new(Class {
        free: Vec::new(),
        parked: Vec::new(),
        spans: Vec::new(),
        evacuating: Vec::new(),
    })
}; CLASSES];

impl Class {
    /// Take a free chunk off the list, from a fresh span if it is empty.
    fn pop(&mut self, class: usize) -> usize {
        if self.free.is_empty() {
            self.grow(class);
        }
        let p = self.free.pop().expect("a fresh span has chunks");
        let m = meta(head_of(p));
        m.free.store(m.free.load(Relaxed) - 1, Relaxed);
        p
    }

    /// Move up to `n` chunks into `into` (at least one).
    fn refill(&mut self, class: usize, into: &mut Vec<usize>, n: usize) {
        if self.free.is_empty() {
            self.grow(class);
        }
        let at = self.free.len() - self.free.len().min(n);
        for p in self.free.drain(at..) {
            let m = meta(head_of(p));
            m.free.store(m.free.load(Relaxed) - 1, Relaxed);
            into.push(p);
        }
    }

    /// Take back a chunk of this class.
    #[inline]
    fn push(&mut self, p: usize) {
        let m = meta(head_of(p));
        m.free.store(m.free.load(Relaxed) + 1, Relaxed);
        if m.evac.load(Relaxed) {
            self.parked.push(p);
        } else {
            self.free.push(p);
        }
    }

    /// Take a span from the pool, all its chunks free.
    fn grow(&mut self, class: usize) {
        let order = SPAN_ORDERS[class] as usize;
        let head = PAGES.lock().take(order);
        let m = meta(head);
        m.off.store(0, Relaxed);
        m.evac.store(false, Relaxed);
        m.class.store(class as u8, Relaxed);
        for i in 1..1usize << order {
            let u = meta(head + i);
            u.state.store(INSIDE, Relaxed);
            u.off.store(i as u8, Relaxed);
        }
        let (size, n) = (class_size(class), per_span(class));
        m.free.store(n as u16, Relaxed);
        let base = addr_of(head);
        // Highest first, so the lowest addresses go out first.
        self.free.extend((0..n).rev().map(|i| base + i * size));
        self.spans.push(head as u32);
        HELD.fetch_add(span_bytes(class), Relaxed);
    }

    /// Give span `head` back to the pool; its chunks are all free, in
    /// `free` or `parked`.
    fn release(&mut self, class: usize, head: usize) {
        let base = addr_of(head);
        let end = base + span_bytes(class);
        let m = meta(head);
        let list = if m.evac.load(Relaxed) {
            &mut self.parked
        } else {
            &mut self.free
        };
        list.retain(|&p| p < base || p >= end);
        if let Some(i) = self.spans.iter().position(|&h| h as usize == head) {
            self.spans.swap_remove(i);
        }
        m.evac.store(false, Relaxed);
        m.free.store(0, Relaxed);
        PAGES.lock().give(head, SPAN_ORDERS[class] as usize);
        HELD.fetch_sub(span_bytes(class), Relaxed);
    }

    /// Start evacuating span `head`: its free chunks leave the list.
    fn evacuate(&mut self, class: usize, head: usize, tick: u64) {
        meta(head).evac.store(true, Relaxed);
        let (base, end) = (addr_of(head), addr_of(head) + span_bytes(class));
        let Class { free, parked, .. } = self;
        free.retain(|&p| {
            let ours = p >= base && p < end;
            if ours {
                parked.push(p);
            }
            !ours
        });
        self.evacuating.push((head as u32, tick));
        EVACUATING.fetch_add(1, Relaxed);
    }

    /// Stop evacuating span `head`, which keeps its entries.
    fn keep(&mut self, class: usize, head: usize) {
        meta(head).evac.store(false, Relaxed);
        let (base, end) = (addr_of(head), addr_of(head) + span_bytes(class));
        let Class { free, parked, .. } = self;
        parked.retain(|&p| {
            let ours = p >= base && p < end;
            if ours {
                free.push(p);
            }
            !ours
        });
    }
}

/// `len` bytes of zeroed memory straight from the kernel, page-aligned and
/// outside every allocator's arena, so unmapping it returns it at once.
/// Release with [`unmap`] and the same `len`.
pub fn map_anon(len: usize) -> NonNull<u8> {
    #[cfg(unix)]
    // SAFETY: a fresh private anonymous mapping; nothing else refers to it.
    unsafe {
        let p = libc::mmap(
            std::ptr::null_mut(),
            len,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_NORESERVE,
            -1,
            0,
        );
        if p == libc::MAP_FAILED {
            std::alloc::handle_alloc_error(anon_layout(len));
        }
        NonNull::new_unchecked(p.cast())
    }
    #[cfg(not(unix))]
    // SAFETY: `anon_layout` is nonzero-sized and valid.
    unsafe {
        let p = std::alloc::alloc_zeroed(anon_layout(len));
        NonNull::new(p).unwrap_or_else(|| std::alloc::handle_alloc_error(anon_layout(len)))
    }
}

/// Return memory from [`map_anon`].
///
/// # Safety
/// `p` and `len` must come from one [`map_anon`] call, and nothing may use
/// the memory afterwards.
pub unsafe fn unmap(p: NonNull<u8>, len: usize) {
    #[cfg(unix)]
    // SAFETY: the caller's contract: a whole mapping, used no more.
    unsafe {
        libc::munmap(p.as_ptr().cast(), len);
    }
    #[cfg(not(unix))]
    // SAFETY: the caller's contract: one `alloc_zeroed` with this layout.
    unsafe {
        std::alloc::dealloc(p.as_ptr(), anon_layout(len));
    }
}

/// The layout [`map_anon`] stands for: page-aligned `len` bytes.
fn anon_layout(len: usize) -> std::alloc::Layout {
    std::alloc::Layout::from_size_align(len, 4096).expect("mapping layout")
}

/// Per-thread chunk caches, one list per class; drained to [`CENTRAL`]
/// when the thread exits.
struct Magazines([Vec<usize>; CLASSES]);

impl Drop for Magazines {
    fn drop(&mut self) {
        for (class, v) in self.0.iter_mut().enumerate() {
            if !v.is_empty() {
                let mut c = CENTRAL[class].lock();
                for p in v.drain(..) {
                    c.push(p);
                }
            }
        }
    }
}

thread_local! {
    static MAG: RefCell<Magazines> =
        RefCell::new(Magazines(std::array::from_fn(|_| Vec::new())));
}

/// Whether chunk `p` is in a span being evacuated. Only a hint outside the
/// class's lock.
#[inline]
fn in_evacuating(p: usize) -> bool {
    meta(head_of(p)).evac.load(Relaxed)
}

/// A [`STEP`]-aligned chunk of at least `size` bytes and the class that
/// [`free`] takes back, or `None` for sizes beyond [`MAX_SLAB`].
#[inline]
pub fn alloc(size: usize) -> Option<(NonNull<u8>, u8)> {
    let class = class_of(size)?;
    let p = MAG
        .try_with(|m| {
            let mut m = m.borrow_mut();
            let v = &mut m.0[class];
            loop {
                let p = match v.pop() {
                    Some(p) => p,
                    None => {
                        CENTRAL[class].lock().refill(class, v, batch(class));
                        v.pop().expect("refill returns at least one chunk")
                    }
                };
                // A chunk cached before its span began evacuating goes back
                // rather than start an entry that would have to move.
                if EVACUATING.load(Relaxed) != 0 && in_evacuating(p) {
                    CENTRAL[class].lock().push(p);
                    continue;
                }
                return p;
            }
        })
        .unwrap_or_else(|_| {
            // The thread is tearing down its TLS (an epoch flush on exit
            // can allocate-free through here); go to the lists directly.
            CENTRAL[class].lock().pop(class)
        });
    debug_assert_eq!(p % STEP, 0);
    // SAFETY: chunk addresses lie in the slab's reservation, never null.
    Some((unsafe { NonNull::new_unchecked(p as *mut u8) }, class as u8))
}

/// Give this thread's cached chunks back to their classes. A thread that
/// frees chunks without allocating (the thread moving entries), or that
/// went idle, would otherwise keep them for good, and a span with one of
/// them cached can never be emptied.
pub fn flush_thread_cache() {
    let _ = MAG.try_with(|m| {
        let mut m = m.borrow_mut();
        for (class, v) in m.0.iter_mut().enumerate() {
            if !v.is_empty() {
                let mut c = CENTRAL[class].lock();
                for p in v.drain(..) {
                    c.push(p);
                }
            }
        }
    });
}

/// A chunk of `class` for an entry moving out of an evacuating span: off
/// the class's list, so never in an evacuating span.
pub(crate) fn alloc_moved(class: u8) -> NonNull<u8> {
    let p = CENTRAL[class as usize].lock().pop(class as usize);
    // SAFETY: as in `alloc`.
    unsafe { NonNull::new_unchecked(p as *mut u8) }
}

/// Return a chunk to its class. `p` must come from [`alloc`] with this
/// `class` and not have been freed since.
#[inline]
pub fn free(p: NonNull<u8>, class: u8) {
    let class = class as usize;
    debug_assert!(class < CLASSES);
    let p = p.as_ptr() as usize;
    if EVACUATING.load(Relaxed) != 0 && in_evacuating(p) {
        CENTRAL[class].lock().push(p);
        return;
    }
    let done = MAG.try_with(|m| {
        let mut m = m.borrow_mut();
        let v = &mut m.0[class];
        v.push(p);
        let cap = 2 * batch(class);
        if v.len() > cap {
            let mut c = CENTRAL[class].lock();
            for p in v.drain(cap / 2..) {
                c.push(p);
            }
        }
    });
    if done.is_err() {
        CENTRAL[class].lock().push(p);
    }
}

/// An evacuating span: where its chunks start, their size and how many.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Evacuating {
    pub base: usize,
    pub size: usize,
    pub chunks: usize,
}

/// The spans evacuating now, for the cache to move their entries out of.
pub(crate) fn evacuating() -> Vec<Evacuating> {
    let mut out = Vec::new();
    if EVACUATING.load(Relaxed) == 0 {
        return out;
    }
    for (class, c) in CENTRAL.iter().enumerate() {
        let c = c.lock();
        out.extend(c.evacuating.iter().map(|&(h, _)| Evacuating {
            base: addr_of(h as usize),
            size: class_size(class),
            chunks: per_span(class),
        }));
    }
    out
}

/// What the slab holds.
#[derive(Clone, Copy, Debug, Default)]
pub struct Usage {
    /// Bytes of spans classes hold.
    pub held: usize,
    /// Bytes of regions made usable and resident: the spans held and the
    /// free pool, less the huge pages of it given back to the kernel.
    pub mapped: usize,
    /// Bytes of free chunks in the classes' lists, parked ones included.
    pub free: usize,
    /// Spans evacuating.
    pub evacuating: usize,
    /// One span of every class that holds any: what the slab takes however
    /// small the cache, as memcached gives every class it uses a page
    /// whatever its limit.
    pub floor: usize,
}

pub fn usage() -> Usage {
    let (mut free, mut floor) = (0, 0);
    for (class, c) in CENTRAL.iter().enumerate() {
        let c = c.lock();
        free += (c.free.len() + c.parked.len()) * class_size(class);
        if !c.spans.is_empty() {
            floor += span_bytes(class);
        }
    }
    Usage {
        held: HELD.load(Relaxed),
        mapped: MAPPED.load(Relaxed),
        free,
        evacuating: EVACUATING.load(Relaxed),
        floor,
    }
}

/// Ticks of [`maintain`] an evacuation may take before it is given up
/// (its last chunks are cached by an idle thread, or belong to entries the
/// caller cannot move).
const EVAC_TICKS: u64 = 16;
/// Bytes of live chunks one [`maintain`] sets moving, at most.
const MOVE_PER_TICK: usize = 16 << 20;

static TICK: AtomicUsize = AtomicUsize::new(0);
static MAINTAIN: Mutex<()> = Mutex::new(());

/// Every quarter of a second or so: give back the spans whose chunks are all free, and
/// start evacuating the emptiest spans of every class that has more than
/// a span's worth of chunks free besides what its magazines turn over.
pub fn maintain() {
    let Some(_one) = MAINTAIN.try_lock() else {
        return;
    };
    let tick = TICK.fetch_add(1, Relaxed) as u64 + 1;
    let mut moving = 0;
    for (class, c) in CENTRAL.iter().enumerate() {
        let mut c = c.lock();
        if c.spans.is_empty() {
            continue;
        }
        let n = per_span(class);
        let size = class_size(class);
        // Finished, and stuck, evacuations.
        let mut i = 0;
        while i < c.evacuating.len() {
            let (h, since) = c.evacuating[i];
            let head = h as usize;
            if meta(head).free.load(Relaxed) as usize == n {
                c.evacuating.swap_remove(i);
                c.release(class, head);
                EVACUATING.fetch_sub(1, Relaxed);
            } else if tick - since > EVAC_TICKS {
                c.evacuating.swap_remove(i);
                c.keep(class, head);
                EVACUATING.fetch_sub(1, Relaxed);
            } else {
                i += 1;
            }
        }
        // Room the magazines turn over.
        let slack = batch(class);
        if c.free.len() <= slack {
            continue;
        }
        // The class's spans with free chunks, emptiest first.
        let mut spans: Vec<(usize, usize)> = c
            .spans
            .iter()
            .map(|&h| h as usize)
            .filter(|&h| !meta(h).evac.load(Relaxed))
            .map(|h| (meta(h).free.load(Relaxed) as usize, h))
            .filter(|&(f, _)| f > 0)
            .collect();
        spans.sort_unstable_by_key(|&(f, _)| std::cmp::Reverse(f));
        let mut excess = c.free.len() - slack;
        for (f, head) in spans {
            if excess < n {
                break;
            }
            if f == n {
                c.release(class, head);
            } else {
                let live = (n - f) * size;
                if moving + live > MOVE_PER_TICK {
                    break;
                }
                moving += live;
                c.evacuate(class, head, tick);
            }
            excess -= n;
        }
    }
    let spans = PAGES
        .lock()
        .drain(tick, MOVE_PER_TICK.saturating_sub(moving));
    for (head, class) in spans {
        let mut c = CENTRAL[class].lock();
        let m = meta(head);
        if m.state.load(Relaxed) != USED
            || m.class.load(Relaxed) as usize != class
            || m.evac.load(Relaxed)
            || !c.spans.contains(&(head as u32))
        {
            continue;
        }
        if m.free.load(Relaxed) as usize == per_span(class) {
            c.release(class, head);
        } else {
            c.evacuate(class, head, tick);
        }
    }
    PAGES.lock().cool();
}

impl Pages {
    /// Pick huge pages to drain when the free spans inside huge pages still
    /// partly in use come to more than a huge page and 1/128 of what is resident: the
    /// least used first, while their used spans come to at most `budget`
    /// bytes. Returns those spans with their classes, for the caller to
    /// evacuate under their classes' locks. Drains that have not finished
    /// in a while are given up.
    fn drain(&mut self, tick: u64, budget: usize) -> Vec<(usize, usize)> {
        self.draining.retain(|&(hp, since)| {
            let m = meta(hp as usize);
            let on = m.drain.load(Relaxed) && tick - since <= 2 * EVAC_TICKS;
            if !on {
                m.drain.store(false, Relaxed);
            }
            on
        });
        // Used units of every resident huge page that is not one span's.
        let mut pages = Vec::new();
        let mut scattered = 0;
        for hp in (0..self.next).step_by(HUGE_UNITS) {
            let m = meta(hp);
            if m.cold.load(Relaxed)
                || m.drain.load(Relaxed)
                || m.state.load(Relaxed) == INSIDE
                || m.order.load(Relaxed) as usize >= HUGE_ORDER
            {
                continue;
            }
            let (mut u, mut used) = (hp, 0);
            while u < hp + HUGE_UNITS {
                let h = meta(u);
                let len = 1usize << h.order.load(Relaxed);
                if h.state.load(Relaxed) == USED {
                    used += len;
                }
                u += len;
            }
            if used < HUGE_UNITS {
                scattered += (HUGE_UNITS - used) * UNIT;
                pages.push((used, hp));
            }
        }
        let resident = MAPPED.load(Relaxed);
        let allowed = HUGE + resident / 128;
        if scattered <= allowed {
            return Vec::new();
        }
        pages.sort_unstable();
        let mut want = (scattered - allowed).div_ceil(HUGE);
        let (mut moving, mut spans) = (0, Vec::new());
        for (used, hp) in pages {
            if want == 0 || moving + used * UNIT > budget {
                break;
            }
            moving += used * UNIT;
            want -= 1;
            meta(hp).drain.store(true, Relaxed);
            self.draining.push((hp as u32, tick));
            let mut u = hp;
            while u < hp + HUGE_UNITS {
                let h = meta(u);
                if h.state.load(Relaxed) == USED {
                    spans.push((u, h.class.load(Relaxed) as usize));
                }
                u += 1usize << h.order.load(Relaxed);
            }
        }
        spans
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every size maps to a class whose chunk fits it, wastes at most a
    /// sixteenth (plus one [`STEP`]), and is [`STEP`]-granular.
    #[test]
    fn classes_cover_all_sizes() {
        let mut prev = 0;
        for c in 0..CLASSES {
            let s = class_size(c);
            assert!(s > prev, "sizes must increase");
            assert_eq!(s % STEP, 0);
            assert_eq!(class_of(s), Some(c), "a class serves its own size");
            prev = s;
        }
        assert_eq!(class_size(0), STEP);
        assert_eq!(class_size(CLASSES - 1), MAX_SLAB);
        for size in 1..=MAX_SLAB {
            let c = class_of(size).expect("in range");
            let s = class_size(c);
            assert!(s >= size);
            assert!(s - size < size / 16 + STEP, "waste at {size}: {}", s - size);
            if c > 0 {
                assert!(class_size(c - 1) < size, "not the tightest class");
            }
        }
        assert_eq!(class_of(MAX_SLAB + 1), None);
    }

    /// Every class's span holds enough chunks and wastes little at its end.
    #[test]
    fn spans_fit_their_classes() {
        for (c, &order) in SPAN_ORDERS.iter().enumerate() {
            let (span, size) = (span_bytes(c), class_size(c));
            assert!(span / size >= MIN_CHUNKS, "class {c}");
            assert!(
                span / size <= u16::MAX as usize,
                "class {c}: chunks count in a u16"
            );
            assert!(
                (span % size) * MAX_TAIL <= span,
                "class {c}: tail {}",
                span % size
            );
            assert!(order as usize <= MAX_SPAN_ORDER);
        }
    }

    #[test]
    fn chunks_are_aligned_distinct_and_writable() {
        let mut held = Vec::new();
        for size in [1, 64, 65, 240, 1024, 1088, 4160, MAX_SLAB] {
            for _ in 0..10 {
                let (p, c) = alloc(size).expect("slab size");
                assert_eq!(p.as_ptr() as usize % STEP, 0);
                assert!(class_size(c as usize) >= size);
                // SAFETY: the chunk is at least `size` writable bytes.
                unsafe {
                    std::ptr::write_bytes(p.as_ptr(), 0xAB, size);
                }
                held.push((p, c));
            }
        }
        let mut addrs: Vec<usize> = held.iter().map(|(p, _)| p.as_ptr() as usize).collect();
        addrs.sort_unstable();
        addrs.dedup();
        assert_eq!(addrs.len(), held.len(), "live chunks never overlap");
        for (p, c) in held {
            free(p, c);
        }
    }

    /// Chunks freed on other threads are reusable everywhere afterwards;
    /// exiting threads drain their magazines back to the shared lists.
    #[test]
    fn cross_thread_churn() {
        let (tx, rx) = std::sync::mpsc::sync_channel::<(usize, u8)>(64);
        let freer = std::thread::spawn(move || {
            for (addr, class) in rx {
                // SAFETY: forwarded straight from `alloc` on the other thread.
                free(unsafe { NonNull::new_unchecked(addr as *mut u8) }, class);
            }
        });
        for round in 0..1000 {
            let size = 64 + (round % 32) * 40;
            let (p, c) = alloc(size).unwrap();
            // SAFETY: chunk is at least `size` bytes.
            unsafe { std::ptr::write_bytes(p.as_ptr(), round as u8, size) };
            tx.send((p.as_ptr() as usize, c)).unwrap();
        }
        drop(tx);
        freer.join().unwrap();
        let (p, c) = alloc(128).unwrap();
        free(p, c);
    }

    /// Buddies split and merge back; listed free spans are marked so.
    #[test]
    fn buddies_split_and_merge() {
        let mut p = PAGES.lock();
        let a = p.take(0);
        let b = p.take(0);
        let c = p.take(3);
        assert_ne!(a, b);
        assert_eq!(c % 8, 0, "spans are aligned to their size");
        p.give(a, 0);
        p.give(b, 0);
        p.give(c, 3);
        for (k, s) in p.free.iter().enumerate() {
            for &h in s {
                assert_eq!(meta(h as usize).state.load(Relaxed), FREE);
                assert_eq!(meta(h as usize).order.load(Relaxed) as usize, k);
                assert_eq!(h as usize % (1 << k), 0);
            }
        }
    }
}
