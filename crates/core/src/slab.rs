//! Process-wide size-class slab for entry allocations.
//!
//! Entries are allocated on one worker thread and freed by the thread that
//! retired them (the writer that replaced, deleted or evicted them, not
//! always the one that allocated them; an exited thread's leftovers go to
//! whichever thread flushes next), so the slab is global: per-class free
//! lists under short mutexes, fronted by unsynchronised per-thread
//! magazines that refill and flush in batches of ~[`BATCH_BYTES`]. Chunks
//! are carved from [`REGION`]-sized mappings aligned to 2 MiB and advised
//! `MADV_HUGEPAGE`, so the entry working set sits on huge pages (glibc's
//! heap left the dTLB missing about twice per looked-up key), and every
//! class size is a multiple of [`STEP`] (32 bytes), so an entry's 32-byte
//! header never straddles a cache line — the padded-allocation trick this
//! replaces is not needed.
//!
//! Sizes above [`MAX_SLAB`] are not served; the caller keeps those on the
//! global allocator. Memory is never returned to the kernel: the cache is
//! bounded by its byte budget, so the slab holds its high-water mark, the
//! way the arena of a long-lived glibc process does.

use std::cell::RefCell;
use std::ptr::NonNull;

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
/// A magazine refill or flush moves about this many bytes of chunks, so
/// list-lock traffic amortises over many operations for every class.
const BATCH_BYTES: usize = 64 << 10;
/// Bytes carved from the kernel at a time; a multiple of [`HUGE`].
const REGION: usize = 8 << 20;
const HUGE: usize = 2 << 20;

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
pub fn class_size(class: usize) -> usize {
    if class < LINEAR {
        return (class + 1) * STEP;
    }
    let g = class - LINEAR;
    let k = LINEAR_MAX.trailing_zeros() as usize + g / PER_DOUBLING;
    (1 << k) + (g % PER_DOUBLING + 1) * (1 << (k - PER_DOUBLING_BITS))
}

/// Chunks a magazine moves per refill/flush.
#[inline]
fn batch(class: usize) -> usize {
    (BATCH_BYTES / class_size(class)).clamp(1, 32)
}

/// The shared side: per-class free lists and the bump region chunks are
/// carved from. Chunk addresses travel as `usize` so the containers stay
/// plain `Send + Sync` data.
struct Central {
    free: [Mutex<Vec<usize>>; CLASSES],
    /// `(cursor, end)` of the region being carved; `(0, 0)` before the first.
    bump: Mutex<(usize, usize)>,
}

static CENTRAL: Central = Central {
    free: [const { Mutex::new(Vec::new()) }; CLASSES],
    bump: Mutex::new((0, 0)),
};

impl Central {
    /// Move up to `n` chunks of `class` into `into` (at least one), from
    /// the free list if it has any, else carved fresh from the region.
    fn refill(&self, class: usize, into: &mut Vec<usize>, n: usize) {
        {
            let mut free = self.free[class].lock();
            if !free.is_empty() {
                let at = free.len() - free.len().min(n);
                into.extend(free.drain(at..));
                return;
            }
        }
        let size = class_size(class);
        let need = size * n;
        let mut bump = self.bump.lock();
        if bump.1 - bump.0 < need {
            // The tail that does not fit is wasted: under 1 % of a region.
            let base = map_region();
            *bump = (base, base + REGION);
        }
        let mut cur = bump.0;
        bump.0 += need;
        for _ in 0..n {
            into.push(cur);
            cur += size;
        }
    }

    fn flush(&self, class: usize, from: &mut Vec<usize>, keep: usize) {
        self.free[class].lock().extend(from.drain(keep..));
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
            libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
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

/// A `REGION`-byte mapping aligned to [`HUGE`] and advised towards huge
/// pages. Never unmapped; regions live as long as the process.
///
/// Miri takes the allocator path: it treats a mapping as one allocation
/// and cannot unmap part of it.
fn map_region() -> usize {
    #[cfg(all(unix, not(miri)))]
    // SAFETY: only the surplus head and tail of a fresh mapping are
    // unmapped, and nothing has handed out addresses in them yet.
    unsafe {
        let len = REGION + HUGE;
        let p = map_anon(len).as_ptr().cast::<libc::c_void>();
        let addr = p as usize;
        let aligned = (addr + HUGE - 1) & !(HUGE - 1);
        if aligned > addr {
            libc::munmap(p, aligned - addr);
        }
        let tail = addr + len - (aligned + REGION);
        if tail > 0 {
            libc::munmap((aligned + REGION) as *mut libc::c_void, tail);
        }
        #[cfg(target_os = "linux")]
        libc::madvise(aligned as *mut libc::c_void, REGION, libc::MADV_HUGEPAGE);
        aligned
    }
    #[cfg(any(not(unix), miri))]
    // SAFETY: fresh allocation of a nonzero, valid layout; leaked on purpose.
    unsafe {
        let layout = std::alloc::Layout::from_size_align(REGION, 64).expect("region layout");
        let p = std::alloc::alloc(layout);
        if p.is_null() {
            std::alloc::handle_alloc_error(layout);
        }
        p as usize
    }
}

/// Per-thread chunk caches, one list per class; drained to [`CENTRAL`]
/// when the thread exits.
struct Magazines([Vec<usize>; CLASSES]);

impl Drop for Magazines {
    fn drop(&mut self) {
        for (class, v) in self.0.iter_mut().enumerate() {
            if !v.is_empty() {
                CENTRAL.flush(class, v, 0);
            }
        }
    }
}

thread_local! {
    static MAG: RefCell<Magazines> =
        RefCell::new(Magazines(std::array::from_fn(|_| Vec::new())));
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
            if let Some(p) = v.pop() {
                return p;
            }
            CENTRAL.refill(class, v, batch(class));
            v.pop().expect("refill returns at least one chunk")
        })
        .unwrap_or_else(|_| {
            // The thread is tearing down its TLS (an epoch flush on exit
            // can allocate-free through here); go to the lists directly.
            let mut one = Vec::with_capacity(1);
            CENTRAL.refill(class, &mut one, 1);
            one[0]
        });
    debug_assert_eq!(p % STEP, 0);
    // SAFETY: chunk addresses come from `map_region`, never null.
    Some((unsafe { NonNull::new_unchecked(p as *mut u8) }, class as u8))
}

/// Return a chunk to its class. `p` must come from [`alloc`] with this
/// `class` and not have been freed since.
#[inline]
pub fn free(p: NonNull<u8>, class: u8) {
    let class = class as usize;
    debug_assert!(class < CLASSES);
    let done = MAG.try_with(|m| {
        let mut m = m.borrow_mut();
        let v = &mut m.0[class];
        v.push(p.as_ptr() as usize);
        let cap = 2 * batch(class);
        if v.len() > cap {
            CENTRAL.flush(class, v, cap / 2);
        }
    });
    if done.is_err() {
        CENTRAL.free[class].lock().push(p.as_ptr() as usize);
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
}
