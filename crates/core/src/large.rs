//! Memory for entries larger than the slab serves ([`MAX_SLAB`](super::slab::MAX_SLAB)).
//!
//! Each gets whole pages of its own from one reserved stretch of address
//! space, and its pages go back to the kernel the moment it is freed
//! (`MADV_DONTNEED`; the addresses are reused, lowest and tightest first),
//! but for a few kept warm for the next entry (`set_warm_limit`).
//! So what large entries make resident is their own size rounded up to a
//! page, whatever order they come and go in: there is no heap around them
//! whose holes stay resident, as there was in glibc's, which had to be
//! measured and taken off the capacity.
//!
//! The cost is a page fault per page of a new entry, on memory the kernel
//! has to zero: the pages are asked for in one call before they are
//! written (`MADV_POPULATE_WRITE`), which is cheaper than faulting them one
//! at a time. Only pages about to be written: an entry whose value arrives
//! a part at a time is [`reserve`]d and [`commit`]ted as it fills, so that
//! a value announced and never sent holds addresses and no memory.

use std::ptr::NonNull;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

/// Bytes handed out and not freed, rounded up to pages.
static IN_USE: AtomicUsize = AtomicUsize::new(0);

/// Bytes of freed entries' pages kept resident for the next ones, and how
/// many may be.
static WARM: AtomicUsize = AtomicUsize::new(0);
static WARM_LIMIT: AtomicUsize = AtomicUsize::new(0);

/// Bytes large entries hold, rounded up to pages.
pub fn in_use() -> usize {
    IN_USE.load(Relaxed)
}

/// Bytes of pages kept resident with no entry in them.
pub fn warm() -> usize {
    WARM.load(Relaxed)
}

/// Keep at most `limit` bytes of freed entries' pages resident for the
/// entries that follow, and give back what is over now.
pub fn set_warm_limit(limit: usize) {
    WARM_LIMIT.store(limit, Relaxed);
    if WARM.load(Relaxed) > limit {
        imp::trim(limit);
    }
}

/// Give up to `want` bytes of the pages kept resident back to the kernel now.
pub(crate) fn give_back(want: usize) {
    let warm = WARM.load(Relaxed);
    if warm > 0 {
        imp::trim(warm.saturating_sub(want));
    }
}

/// The kernel's page size: large entries are rounded up to it, and the
/// slab gives free memory back in whole pages.
#[inline]
pub(crate) fn page() -> usize {
    static PAGE: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *PAGE.get_or_init(|| {
        #[cfg(all(unix, not(miri)))]
        // SAFETY: sysconf only reads a constant.
        let p = usize::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) }).unwrap_or(4096);
        #[cfg(any(not(unix), miri))]
        let p = 4096;
        p
    })
}

/// What an entry of `size` bytes takes: whole pages.
#[inline]
pub fn round(size: usize) -> usize {
    let page = page();
    size.saturating_add(page - 1) & !(page - 1)
}

#[cfg(all(target_os = "linux", not(miri)))]
mod imp {
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::atomic::Ordering::Relaxed;

    use parking_lot::Mutex;

    use super::{WARM, WARM_LIMIT};

    /// The arena is made usable this much at a time.
    const STEP: usize = 64 << 20;
    /// A warm range shorter than this serves no entry; it is given back.
    const MIN_WARM: usize = super::super::slab::MAX_SLAB;

    /// Free address ranges, by start and by length then start.
    pub(super) struct Ranges {
        by_addr: BTreeMap<usize, usize>,
        by_len: BTreeSet<(usize, usize)>,
    }

    impl Ranges {
        pub(super) const fn new() -> Self {
            Self {
                by_addr: BTreeMap::new(),
                by_len: BTreeSet::new(),
            }
        }

        #[cfg(test)]
        pub(super) fn len_at(&self, a: usize) -> Option<usize> {
            self.by_addr.get(&a).copied()
        }

        /// Add `len` bytes at `a`, merged with the ranges they touch.
        pub(super) fn insert(&mut self, mut a: usize, mut len: usize) {
            if let Some((&pa, &pl)) = self.by_addr.range(..a).next_back()
                && pa + pl == a
            {
                self.remove(pa, pl);
                a = pa;
                len += pl;
            }
            if let Some(&nl) = self.by_addr.get(&(a + len)) {
                self.remove(a + len, nl);
                len += nl;
            }
            self.by_addr.insert(a, len);
            self.by_len.insert((len, a));
        }

        fn remove(&mut self, a: usize, len: usize) {
            self.by_addr.remove(&a);
            self.by_len.remove(&(len, a));
        }

        /// Take `len` bytes off the tightest range that has them, lowest
        /// first; the rest of the range, if any, is returned as well.
        pub(super) fn take(&mut self, len: usize) -> Option<(usize, Option<(usize, usize)>)> {
            let &(have, at) = self.by_len.range((len, 0)..).next()?;
            self.remove(at, have);
            Some((at, (have > len).then(|| (at + len, have - len))))
        }
    }

    /// Free ranges below `top`: `cold` ones are not resident, `warm` ones
    /// are, with the bytes their last entry left in them.
    struct Arena {
        base: usize,
        len: usize,
        /// Bytes from `base` made usable so far.
        top: usize,
        cold: Ranges,
        warm: Ranges,
    }

    static ARENA: Mutex<Arena> = Mutex::new(Arena {
        base: 0,
        len: 0,
        top: 0,
        cold: Ranges::new(),
        warm: Ranges::new(),
    });

    impl Arena {
        /// Make at least `len` more bytes usable, as one free range.
        fn grow(&mut self, len: usize) {
            if self.len == 0 {
                self.reserve();
            }
            let more = len.next_multiple_of(STEP);
            assert!(
                self.top + more <= self.len,
                "the address space for large entries is used up"
            );
            let at = self.base + self.top;
            // SAFETY: the range lies in the reservation and is not in use.
            // Small pages: a huge one under a few entries would be resident
            // whole.
            unsafe {
                if libc::mprotect(
                    at as *mut libc::c_void,
                    more,
                    libc::PROT_READ | libc::PROT_WRITE,
                ) != 0
                {
                    std::alloc::handle_alloc_error(
                        std::alloc::Layout::from_size_align(more, 4096).expect("layout"),
                    );
                }
                libc::madvise(at as *mut libc::c_void, more, libc::MADV_NOHUGEPAGE);
            }
            self.top += more;
            self.cold.insert(at, more);
        }

        /// Reserve address space: as much as the system lets us of 512 GiB.
        fn reserve(&mut self) {
            let mut len: usize = 1 << 39;
            loop {
                // SAFETY: a fresh inaccessible mapping; nothing refers to it.
                let p = unsafe {
                    libc::mmap(
                        std::ptr::null_mut(),
                        len,
                        libc::PROT_NONE,
                        libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_NORESERVE,
                        -1,
                        0,
                    )
                };
                if p != libc::MAP_FAILED {
                    self.base = p as usize;
                    self.len = len;
                    return;
                }
                assert!(len > STEP, "cannot reserve address space for large entries");
                len /= 2;
            }
        }
    }

    /// Hand the pages of `len` bytes at `at` back to the kernel.
    pub(super) fn discard(at: usize, len: usize) {
        // SAFETY: the range is in the arena and holds nothing in use.
        unsafe {
            libc::madvise(at as *mut libc::c_void, len, libc::MADV_DONTNEED);
        }
    }

    /// `len` bytes of address space, and whether their pages are resident
    /// already (a warm range) rather than still to be asked for.
    pub fn alloc(len: usize) -> (*mut u8, bool) {
        let mut arena = ARENA.lock();
        // Pages that are resident already, if a warm range has enough.
        if let Some((at, rest)) = arena.warm.take(len) {
            let mut gone = len;
            match rest {
                Some((a, l)) if l >= MIN_WARM => arena.warm.insert(a, l),
                Some((a, l)) => {
                    gone += l;
                    discard(a, l);
                    arena.cold.insert(a, l);
                }
                None => {}
            }
            WARM.fetch_sub(gone, Relaxed);
            return (at as *mut u8, true);
        }
        let at = loop {
            match arena.cold.take(len) {
                Some((at, rest)) => {
                    if let Some((a, l)) = rest {
                        arena.cold.insert(a, l);
                    }
                    break at;
                }
                None => arena.grow(len),
            }
        };
        (at as *mut u8, false)
    }

    /// Have the kernel map the pages of `len` bytes at `at`, zeroed, in one
    /// call rather than a fault for each as they are written. Before Linux
    /// 5.14 this fails and they fault in one by one.
    pub fn populate(at: *mut u8, len: usize) {
        // SAFETY: the range is the caller's and usable.
        unsafe {
            libc::madvise(at.cast(), len, libc::MADV_POPULATE_WRITE);
        }
    }

    /// # Safety
    /// `p` and `len` must come from one [`alloc`], used no more.
    /// `resident` says that all its pages are: only then may they be kept
    /// for the next entry.
    pub unsafe fn free(p: *mut u8, len: usize, resident: bool) {
        if resident && WARM.load(Relaxed) + len <= WARM_LIMIT.load(Relaxed) {
            WARM.fetch_add(len, Relaxed);
            ARENA.lock().warm.insert(p as usize, len);
        } else {
            discard(p as usize, len);
            ARENA.lock().cold.insert(p as usize, len);
        }
    }

    /// Give warm ranges back to the kernel, smallest first, until at most
    /// `limit` bytes are warm.
    pub fn trim(limit: usize) {
        let mut arena = ARENA.lock();
        while WARM.load(Relaxed) > limit {
            let Some(&(len, at)) = arena.warm.by_len.first() else {
                break;
            };
            arena.warm.remove(at, len);
            discard(at, len);
            WARM.fetch_sub(len, Relaxed);
            arena.cold.insert(at, len);
        }
    }
}

#[cfg(not(all(target_os = "linux", not(miri))))]
mod imp {
    fn layout(len: usize) -> std::alloc::Layout {
        std::alloc::Layout::from_size_align(len, 64).expect("entry size overflow")
    }

    pub fn alloc(len: usize) -> (*mut u8, bool) {
        // SAFETY: `len` is not zero.
        let p = unsafe { std::alloc::alloc(layout(len)) };
        if p.is_null() {
            std::alloc::handle_alloc_error(layout(len));
        }
        (p, true)
    }

    pub fn populate(_at: *mut u8, _len: usize) {}

    /// # Safety
    /// `p` and `len` must come from one [`alloc`], used no more.
    pub unsafe fn free(p: *mut u8, len: usize, _resident: bool) {
        // SAFETY: the caller's contract.
        unsafe { std::alloc::dealloc(p, layout(len)) }
    }

    pub fn trim(_limit: usize) {}
}

/// Address space for an entry of `size` bytes, aligned to 64 at least,
/// and how many of its bytes, from its start, are resident and counted
/// ([`in_use`]): all of them (rounded up to pages) if pages kept from an
/// earlier entry serve it, none otherwise. The rest becomes so through
/// [`commit`], before it is written.
///
/// An entry whose value is still to arrive is reserved, not allocated: a
/// value that was announced and never sent then costs addresses, not
/// memory.
pub fn reserve(size: usize) -> (NonNull<u8>, usize) {
    let len = round(size);
    let (p, resident) = imp::alloc(len);
    let done = if resident { len } else { 0 };
    IN_USE.fetch_add(done, Relaxed);
    super::slab::grew();
    // SAFETY: `imp::alloc` returns usable memory or aborts.
    (unsafe { NonNull::new_unchecked(p) }, done)
}

/// Make the first `upto` bytes of a [`reserve`]d entry of `size` bytes
/// resident, of which `done` are: the pages in between are asked for in
/// one call and counted. Returns the new `done`.
pub fn commit(p: NonNull<u8>, size: usize, done: usize, upto: usize) -> usize {
    let to = round(upto.min(size));
    if to <= done {
        return done;
    }
    // Counted before the pages are there, and in `free` until they are gone:
    // whoever looks meanwhile is to find too much, not too little.
    IN_USE.fetch_add(to - done, Relaxed);
    super::slab::grew();
    // SAFETY: `done..to` lies within the entry's pages.
    imp::populate(unsafe { p.as_ptr().add(done) }, to - done);
    to
}

/// Give the kernel back the whole pages in `len` bytes at `p`, part of an
/// entry that is about to be [`free`]d.
///
/// # Safety
/// The bytes must lie in memory from [`reserve`], and nothing may read them
/// again.
#[cfg(unix)]
pub unsafe fn discard_within(p: *const u8, len: usize) {
    #[cfg(all(target_os = "linux", not(miri)))]
    {
        let from = round(p as usize);
        let to = (p as usize + len) & !(page() - 1);
        if to > from {
            imp::discard(from, to - from);
        }
    }
    #[cfg(not(all(target_os = "linux", not(miri))))]
    let _ = (p, len);
}

/// Memory for an entry of `size` bytes, aligned to 64 at least, all of it
/// resident.
#[cfg(test)]
pub fn alloc(size: usize) -> NonNull<u8> {
    let (p, done) = reserve(size);
    commit(p, size, done, size);
    p
}

/// Return memory from [`alloc`], or from [`reserve`] once all of it is
/// [`commit`]ted.
///
/// # Safety
/// `p` must come from [`alloc`] or [`reserve`] with this `size`, and nothing
/// may use the memory afterwards.
pub unsafe fn free(p: NonNull<u8>, size: usize) {
    let len = round(size);
    // SAFETY: the caller's contract.
    unsafe { imp::free(p.as_ptr(), len, true) }
    IN_USE.fetch_sub(len, Relaxed);
}

/// Return memory from [`reserve`] of which only `done` bytes were
/// [`commit`]ted.
///
/// # Safety
/// As for [`free`].
pub unsafe fn free_reserved(p: NonNull<u8>, size: usize, done: usize) {
    // SAFETY: the caller's contract.
    unsafe { imp::free(p.as_ptr(), round(size), done == round(size)) }
    IN_USE.fetch_sub(done, Relaxed);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranges_are_distinct_writable_and_reused() {
        let sizes = [70_000, 65_537, 1 << 20, 300_000];
        let held: Vec<(NonNull<u8>, usize)> = sizes.iter().map(|&s| (alloc(s), s)).collect();
        for (i, &(p, s)) in held.iter().enumerate() {
            // SAFETY: `s` writable bytes.
            unsafe { std::ptr::write_bytes(p.as_ptr(), i as u8 + 1, s) };
        }
        for (i, &(p, s)) in held.iter().enumerate() {
            // SAFETY: written above.
            let bytes = unsafe { std::slice::from_raw_parts(p.as_ptr(), s) };
            assert!(bytes.iter().all(|&b| b == i as u8 + 1), "ranges overlap");
        }
        for (p, s) in held {
            // SAFETY: from `alloc` with this size.
            unsafe { free(p, s) };
        }
        assert_eq!(round(1), page());
        assert_eq!(round(page() + 1), 2 * page());
    }

    /// Free ranges that touch merge, and the tightest serves.
    #[cfg(all(target_os = "linux", not(miri)))]
    #[test]
    fn free_ranges_merge_and_the_tightest_serves() {
        let mut r = imp::Ranges::new();
        r.insert(0x10000, 0x4000);
        r.insert(0x20000, 0x8000);
        r.insert(0x14000, 0x4000);
        assert_eq!(r.len_at(0x10000), Some(0x8000), "two that touch merge");
        r.insert(0x40000, 0x9000);
        // 0x8000 bytes: of the two ranges that long, the lower.
        assert_eq!(r.take(0x8000), Some((0x10000, None)));
        // 0x5000 of the tightest left, and its rest.
        assert_eq!(r.take(0x5000), Some((0x20000, Some((0x25000, 0x3000)))));
        assert_eq!(r.take(0x9001), None);
        assert_eq!(r.take(0x9000), Some((0x40000, None)));
        assert_eq!(r.take(1), None, "the rest of a range is the caller's");
    }
}
