//! Epoch-based reclamation, made for how the cache retires memory: each
//! thread frees what it retired itself, in batches, once no reader can
//! still hold it.
//!
//! [`pin`] makes the [`Guard`] that [`Cache::get_in`](crate::Cache::get_in)
//! borrows entries under; a caller that serves many lookups at once can
//! pin once for all of them.
//!
//! A global epoch counts up. Every thread that pins gets a slot of its own
//! (a 128-byte line) and writes the epoch it saw there; unpinning clears
//! it. Pins nest: only the outermost writes the slot.
//!
//! A thread that unlinks an object hands it to its [`Guard`] with
//! `Guard::defer_drop`, which pushes it on the thread's open bag.
//! [`Guard::flush`] seals that bag with the global epoch, tries to move the
//! epoch on (it moves from `e` to `e + 1` only when every pinned slot shows
//! `e`), and drops every sealed bag of this thread that is two epochs old.
//! Two epochs is enough: a reader that could have found an object pinned
//! at or before the epoch its bag was sealed with, and the epoch cannot
//! pass that by two while such a pin is held.
//!
//! Nothing goes through a shared queue on the way. A flush reads the global
//! epoch, scans the slots, and may make one compare-and-swap; the bags stay
//! with the thread that filled them and are freed there. Slots are reused
//! by later threads and never freed, so there is no limit on threads.
//!
//! A thread's bags are freed by that thread: when it flushes, and every
//! 64 outermost unpins while some wait, so a thread that has
//! stopped writing but still reads frees them too. One that stops pinning
//! altogether keeps its last few batches until it exits. Two things go on a
//! shared list that any thread's flush drains instead: what an exiting
//! thread could not free yet, and index tables replaced by a resize, which
//! are large and retired rarely.

use std::cell::{Cell, UnsafeCell};
use std::collections::VecDeque;
use std::mem::{self, MaybeUninit};
use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicPtr, AtomicU64, AtomicUsize, Ordering::*, fence};

use parking_lot::Mutex;

/// The global epoch, on a line of its own: every flush reads it, and an
/// advance writes it.
#[repr(align(128))]
struct Global(AtomicU64);

static EPOCH: Global = Global(AtomicU64::new(0));
/// The slots, newest first. Slots are pushed and never unlinked.
static SLOTS: AtomicPtr<Slot> = AtomicPtr::new(ptr::null_mut());
/// Bags any thread frees: those of exited threads that were not yet safe
/// to free, and values retired with [`Guard::defer_drop_shared`].
static SHARED: Mutex<Vec<Bag>> = Mutex::new(Vec::new());
/// The epoch of the oldest bag in [`SHARED`], or [`NONE`]: flushes lock the
/// list only when that bag is old enough to free. Written under the lock.
static SHARED_OLDEST: AtomicU64 = AtomicU64::new(NONE);
const NONE: u64 = u64::MAX;

/// Bags this long are sealed by [`Guard::defer_drop`] itself (and freed
/// by a later flush or unpin, outside the caller's locks), so a bag cannot
/// grow without bound between flushes.
const BAG_CAP: usize = 512;

/// Emptied bags' vectors a thread keeps, of 4 KiB each: what steady writes go
/// round with. With 8, batches of evicting SETs took 5 % longer.
/// One write can seal thousands of bags (it reclaims a shard whose entries
/// have all expired), whose vectors would be megabytes for good.
const SPARE_BAGS: usize = 32;

/// A thread with bags waiting tries to free them every this many outermost
/// unpins, so one that stops flushing (it stopped writing) still frees
/// them while it reads.
const UNPIN_COLLECT: u32 = 64;

/// Slots ever made: the next one's [`Slot::index`].
static SLOT_COUNT: AtomicUsize = AtomicUsize::new(0);

/// One thread's pin, read by every flush.
#[repr(align(128))]
struct Slot {
    /// `epoch << 1 | 1` while pinned, 0 while not.
    epoch: AtomicU64,
    /// Held by a live thread.
    in_use: AtomicBool,
    /// Set before the slot is published and never changed after.
    next: AtomicPtr<Slot>,
    /// The slot's number, counting from 0 in the order slots were made.
    /// Slots are reused, so the numbers in use stay below the most threads
    /// ever alive at once.
    index: usize,
}

impl Slot {
    /// Take a free slot, or push a new one.
    fn acquire() -> &'static Slot {
        let mut p = SLOTS.load(Acquire);
        while !p.is_null() {
            // SAFETY: slots are leaked, never freed.
            let s = unsafe { &*p };
            if !s.in_use.load(Relaxed)
                && s.in_use
                    .compare_exchange(false, true, Acquire, Relaxed)
                    .is_ok()
            {
                return s;
            }
            p = s.next.load(Relaxed);
        }
        let s: &'static Slot = Box::leak(Box::new(Slot {
            epoch: AtomicU64::new(0),
            in_use: AtomicBool::new(true),
            next: AtomicPtr::new(ptr::null_mut()),
            index: SLOT_COUNT.fetch_add(1, Relaxed),
        }));
        let mut head = SLOTS.load(Relaxed);
        loop {
            s.next.store(head, Relaxed);
            match SLOTS.compare_exchange_weak(head, s as *const _ as *mut _, Release, Relaxed) {
                Ok(_) => return s,
                Err(h) => head = h,
            }
        }
    }
}

/// Move the global epoch on from `e` if every pinned thread has seen it.
/// The caller read `e` before a `SeqCst` fence, which pairs with the fence
/// every pin makes after writing its slot: a pin the slot reads miss made
/// its fence later, so whatever it can find is unlinked, and sealed in a
/// bag, by threads that see `e` or a later epoch. Read after the fence, `e`
/// could be an epoch newer than the slots seen here. Returns the global
/// epoch after the attempt.
fn try_advance(e: u64) -> u64 {
    let mut p = SLOTS.load(Acquire);
    while !p.is_null() {
        // SAFETY: slots are leaked, never freed.
        let s = unsafe { &*p };
        let w = s.epoch.load(Relaxed);
        if w & 1 == 1 && w >> 1 != e {
            return e;
        }
        p = s.next.load(Relaxed);
    }
    // What the pinned threads did before they last pinned happens before
    // anything freed under the new epoch.
    fence(Acquire);
    match EPOCH.0.compare_exchange(e, e + 1, Release, Relaxed) {
        Ok(_) => e + 1,
        Err(now) => now,
    }
}

/// What can be retired: a handle of one word. (Fetching the chunks of the
/// next few ahead of their drops was tried and gained nothing.)
pub(crate) trait Retire: Send + 'static {}

/// A retired value, of the type its [`Items`] knows. A pointer rather than
/// an integer, so that a handle keeps the provenance of what it points to.
type Word = MaybeUninit<*mut ()>;

/// Values of one type, dropped in one loop by its own code: a word each, and
/// no call through a pointer per value.
struct Items {
    words: Vec<Word>,
    /// [`drop_all`] of the type of all of `words`.
    drop: unsafe fn(&mut [Word]),
}

// SAFETY: holds only `Retire` values, which are `Send`.
unsafe impl Send for Items {}

/// Drop the `T`s in `words`.
///
/// # Safety
/// Each word must hold a `T` written by [`word_of`], and none is used again.
unsafe fn drop_all<T: Retire>(words: &mut [Word]) {
    let items = ptr::slice_from_raw_parts_mut(words.as_mut_ptr().cast::<T>(), words.len());
    // SAFETY: the caller's contract; `word_of` checks size and alignment.
    unsafe { ptr::drop_in_place(items) };
}

#[inline(always)]
fn word_of<T: Retire>(value: T) -> Word {
    const {
        assert!(mem::size_of::<T>() == mem::size_of::<Word>());
        assert!(mem::align_of::<T>() <= mem::align_of::<Word>());
    }
    let mut w = Word::uninit();
    // SAFETY: size and alignment checked above.
    unsafe { w.as_mut_ptr().cast::<T>().write(value) };
    w
}

impl Items {
    const fn new() -> Self {
        /// Of no values.
        unsafe fn none(_: &mut [Word]) {}
        Self {
            words: Vec::new(),
            drop: none,
        }
    }

    fn one<T: Retire>(value: T) -> Self {
        Self {
            words: vec![word_of(value)],
            drop: drop_all::<T>,
        }
    }

    /// Drop every value, and hand back the vector for reuse.
    fn run(mut self) -> Vec<Word> {
        let n = self.words.len();
        // SAFETY: the length is taken off first, so each value is dropped
        // once, here, even if one's drop panics. All are of the type `drop`
        // is for.
        unsafe {
            self.words.set_len(0);
            (self.drop)(std::slice::from_raw_parts_mut(self.words.as_mut_ptr(), n));
        }
        self.words
    }
}

/// Values retired up to the epoch the bag was sealed with.
struct Bag {
    epoch: u64,
    items: Items,
}

impl Bag {
    /// Seal `items` with the current epoch. The unlinks of everything in
    /// the bag come before the epoch read.
    fn seal_now(items: Items) -> Self {
        fence(SeqCst);
        Self {
            epoch: EPOCH.0.load(Relaxed),
            items,
        }
    }

    #[inline]
    fn expired(&self, global: u64) -> bool {
        two_behind(self.epoch, global)
    }
}

/// Whether the global epoch `global` is at least two past `epoch`, so no
/// reader pinned at or before `epoch` is left.
///
/// `global` can be older than `epoch`: a flush works from the epoch it read,
/// and meanwhile another thread can advance it and put a bag sealed with the
/// newer one on the shared list. Such a bag is not old enough, so this must
/// not subtract the other way round and wrap.
#[inline]
fn two_behind(epoch: u64, global: u64) -> bool {
    global >= epoch.saturating_add(2)
}

/// A thread's side of the collector.
struct Local {
    slot: &'static Slot,
    /// Guards alive on this thread.
    pins: Cell<usize>,
    /// Outermost unpins, counted to collect every [`UNPIN_COLLECT`].
    unpins: Cell<u32>,
    /// Retired since the last flush.
    open: UnsafeCell<Items>,
    /// Sealed by earlier flushes, oldest first.
    sealed: UnsafeCell<VecDeque<Bag>>,
    /// Emptied bags' vectors, so a flush allocates nothing: up to
    /// [`SPARE_BAGS`].
    spare: UnsafeCell<Vec<Vec<Word>>>,
}

impl Local {
    fn new() -> Self {
        Self {
            slot: Slot::acquire(),
            pins: Cell::new(0),
            unpins: Cell::new(0),
            open: UnsafeCell::new(Items::new()),
            sealed: UnsafeCell::new(VecDeque::new()),
            spare: UnsafeCell::new(Vec::new()),
        }
    }

    #[inline]
    fn pin(&self) {
        let n = self.pins.get();
        self.pins.set(n + 1);
        if n == 0 {
            let w = EPOCH.0.load(Relaxed) << 1 | 1;
            // The slot write must be visible before any of the pinned
            // thread's loads of shared pointers. On x86 a locked
            // instruction is a full barrier and cheaper than a store and
            // `mfence`; the slot is always 0 here, so the exchange succeeds.
            // The language's memory model has no such rule, so Miri, which
            // checks against that model, takes the portable path.
            //
            // Either way the write is a release: a flush that reads it
            // must see this thread's earlier pin, the one that may have
            // loaded what the flush frees, as over. On x86 the exchange
            // continues the release sequence of the last unpin's store.
            #[cfg(all(any(target_arch = "x86", target_arch = "x86_64"), not(miri)))]
            {
                let _ = self.slot.epoch.compare_exchange(0, w, SeqCst, SeqCst);
                std::sync::atomic::compiler_fence(SeqCst);
            }
            #[cfg(not(all(any(target_arch = "x86", target_arch = "x86_64"), not(miri))))]
            {
                self.slot.epoch.store(w, Release);
                fence(SeqCst);
            }
        }
    }

    #[inline]
    fn unpin(&self) {
        let n = self.pins.get() - 1;
        self.pins.set(n);
        if n == 0 {
            self.slot.epoch.store(0, Release);
            let u = self.unpins.get().wrapping_add(1);
            self.unpins.set(u);
            if u.is_multiple_of(UNPIN_COLLECT)
                // SAFETY: only this thread touches `sealed`.
                && (unsafe { !(*self.sealed.get()).is_empty() }
                    || SHARED_OLDEST.load(Relaxed) != NONE)
            {
                self.collect_unpinned();
            }
        }
    }

    #[cold]
    #[inline(never)]
    fn collect_unpinned(&self) {
        self.flush();
    }

    #[inline]
    fn defer<T: Retire>(&self, value: T) {
        // SAFETY: only this thread touches `open`, and never re-entrantly:
        // nothing here runs a value's code.
        let open = unsafe { &mut *self.open.get() };
        if open.drop as *const () != drop_all::<T> as *const () {
            self.open_for(drop_all::<T>);
        }
        // SAFETY: as above; `open_for` is done with it.
        let open = unsafe { &mut *self.open.get() };
        open.words.push(word_of(value));
        if open.words.len() >= BAG_CAP {
            self.seal_open();
        }
    }

    /// Have the open bag take values that `drop` is for. Its own are sealed
    /// first: a bag holds one type. The cache retires all but one of its
    /// kinds of value one way, and that one as shared.
    #[cold]
    #[inline(never)]
    fn open_for(&self, drop: unsafe fn(&mut [Word])) {
        // SAFETY: only this thread touches `open`.
        if unsafe { !(*self.open.get()).words.is_empty() } {
            self.seal_open();
        }
        // SAFETY: as above.
        unsafe { (*self.open.get()).drop = drop };
    }

    /// Seal the open bag without freeing anything: the caller may hold
    /// a shard's lock.
    #[cold]
    #[inline(never)]
    fn seal_open(&self) {
        // SAFETY: only this thread touches it.
        let sealed = unsafe { &mut *self.sealed.get() };
        sealed.push_back(Bag::seal_now(self.take_open()));
    }

    /// The open bag's values; it goes on empty, for the same type.
    #[inline]
    fn take_open(&self) -> Items {
        // SAFETY: only this thread touches these.
        let (open, spare) = unsafe { (&mut *self.open.get(), &mut *self.spare.get()) };
        Items {
            words: mem::replace(&mut open.words, spare.pop().unwrap_or_default()),
            drop: open.drop,
        }
    }

    /// Seal the open bag, move the epoch on if possible, and drop every
    /// bag of this thread (and of exited threads) that is old enough.
    fn flush(&self) {
        // SAFETY: only this thread touches these, and dropping an item runs
        // no code that pins or retires (an `Entry` or a table frees memory).
        let (open, sealed, spare) = unsafe {
            (
                &mut *self.open.get(),
                &mut *self.sealed.get(),
                &mut *self.spare.get(),
            )
        };
        let shared = SHARED_OLDEST.load(Relaxed);
        if open.words.is_empty() && sealed.is_empty() && shared == NONE {
            return;
        }
        // The epoch to move on from is read before the fence, for
        // `try_advance`; the one that seals the open bag after it, so that
        // the unlinks of everything in the bag come first.
        let seen = EPOCH.0.load(Relaxed);
        fence(SeqCst);
        let e = EPOCH.0.load(Relaxed);
        if !open.words.is_empty() {
            let items = Items {
                words: mem::replace(&mut open.words, spare.pop().unwrap_or_default()),
                drop: open.drop,
            };
            sealed.push_back(Bag { epoch: e, items });
        }
        let global = try_advance(seen);
        // `global` may come from another thread's advance, read here with
        // `Relaxed`: pair with its `Release`, so that the unpins it saw
        // happen before what this frees.
        fence(Acquire);
        while sealed.front().is_some_and(|b| b.expired(global)) {
            let bag = sealed.pop_front().expect("checked above");
            let emptied = bag.items.run();
            if spare.len() < SPARE_BAGS {
                spare.push(emptied);
            }
        }
        if shared != NONE && two_behind(shared, global) {
            collect_shared(global);
        }
    }
}

/// Drop the shared bags that are old enough.
#[cold]
fn collect_shared(global: u64) {
    let ready: Vec<Bag> = {
        let Some(mut o) = SHARED.try_lock() else {
            return;
        };
        let ready = o.extract_if(.., |b| b.expired(global)).collect();
        set_shared_oldest(&o);
        ready
    };
    for b in ready {
        b.items.run();
    }
}

/// Put bags on the shared list.
fn push_shared(bags: impl IntoIterator<Item = Bag>) {
    let mut o = SHARED.lock();
    o.extend(bags);
    set_shared_oldest(&o);
}

/// Record the oldest bag of `list`, which is [`SHARED`] under its lock.
fn set_shared_oldest(list: &[Bag]) {
    let oldest = list.iter().map(|b| b.epoch).min().unwrap_or(NONE);
    SHARED_OLDEST.store(oldest, Relaxed);
}

impl Drop for Local {
    fn drop(&mut self) {
        // Not only in debug builds: the guard points at this, and its slot
        // is another thread's next. A panic here aborts the process.
        assert_eq!(self.pins.get(), 0, "a guard outlived its thread");
        self.flush();
        let sealed = mem::take(self.sealed.get_mut());
        if !sealed.is_empty() {
            push_shared(sealed);
        }
        // The last unpin cleared the slot's epoch.
        self.slot.in_use.store(false, Release);
    }
}

thread_local! {
    static LOCAL: Local = Local::new();
}

/// Pin the current thread: objects that are unlinked from now on are not
/// freed until the returned guard (and every other guard on this thread)
/// is dropped.
#[inline]
pub fn pin() -> Guard {
    match LOCAL.try_with(|l| {
        l.pin();
        l as *const Local
    }) {
        Ok(local) => Guard {
            local,
            owned: false,
        },
        Err(_) => pin_late(),
    }
}

/// A pin taken while this thread's local state is being torn down (from
/// another thread-local destructor): a temporary participant serves it.
#[cold]
fn pin_late() -> Guard {
    let local = Box::into_raw(Box::new(Local::new()));
    // SAFETY: just allocated; freed by the guard's drop.
    unsafe { (*local).pin() };
    Guard { local, owned: true }
}

/// Whether this thread is pinned.
pub(crate) fn pinned() -> bool {
    LOCAL.try_with(|l| l.pins.get() != 0).unwrap_or(true)
}

/// Free all that this thread has retired, waiting for the threads pinned now
/// to be done, but no longer than until `end`. Not while this thread is pinned
/// itself, which would only wait for that. Returns whether nothing is left.
pub(crate) fn drain(end: std::time::Instant) -> bool {
    debug_assert!(!pinned());
    loop {
        let left = LOCAL.try_with(|l| {
            l.flush();
            // SAFETY: only this thread touches these.
            unsafe { !(*l.open.get()).words.is_empty() || !(*l.sealed.get()).is_empty() }
        });
        if !left.unwrap_or(false) {
            return true;
        }
        if std::time::Instant::now() >= end {
            return false;
        }
        std::thread::yield_now();
    }
}

/// A pinned thread: shared pointers loaded while it lives stay valid until
/// it drops.
pub struct Guard {
    /// A raw pointer, so the guard is neither `Send` nor `Sync`: it marks
    /// this thread's slot.
    local: *const Local,
    /// The participant is the guard's own (see [`pin_late`]).
    owned: bool,
}

impl Guard {
    #[inline]
    fn local(&self) -> &Local {
        // SAFETY: the thread-local outlives every guard on its thread (a
        // guard is not `Send`), and an owned one lives until this drops.
        unsafe { &*self.local }
    }

    /// Drop `value` once no thread pinned now can still be using it.
    ///
    /// # Safety
    /// Whatever `value` owns must already be unreachable to any thread
    /// that pins from now on.
    #[inline]
    pub(crate) unsafe fn defer_drop<T: Retire>(&self, value: T) {
        self.local().defer(value);
    }

    /// [`defer_drop`](Self::defer_drop) for a large value retired rarely
    /// (an index table): it goes on a list every thread's flush looks at,
    /// so it is freed soon even if this thread never flushes again.
    ///
    /// # Safety
    /// As for [`defer_drop`](Self::defer_drop).
    #[cold]
    pub(crate) unsafe fn defer_drop_shared<T: Retire>(&self, value: T) {
        push_shared([Bag::seal_now(Items::one(value))]);
    }

    /// A number that no guard on another thread has while this one lives:
    /// the participant's slot, which its thread holds until it exits. The
    /// numbers are dense, below the most threads ever pinned at once, so
    /// they can index per-thread data. A thread that takes over a slot sees
    /// everything its last holder wrote before exiting (the slot is
    /// released and taken with release and acquire).
    #[inline]
    pub(crate) fn participant(&self) -> usize {
        self.local().slot.index
    }

    /// Call `f` with this pin let go of, and pin again after it: what was
    /// borrowed under the pin, which `&mut self` says nothing is, may be freed
    /// meanwhile.
    pub fn unpinned<R>(&mut self, f: impl FnOnce() -> R) -> R {
        /// Pins again even if `f` panics: the guard's drop unpins.
        struct Repin<'a>(&'a Local);
        impl Drop for Repin<'_> {
            fn drop(&mut self) {
                self.0.pin();
            }
        }
        let local = self.local();
        local.unpin();
        let _repin = Repin(local);
        f()
    }

    /// Hand what this thread retired to the collector: free what is old
    /// enough, and try to move the epoch on so the rest will be.
    #[inline]
    pub fn flush(&self) {
        self.local().flush();
    }
}

impl Drop for Guard {
    #[inline]
    fn drop(&mut self) {
        self.local().unpin();
        if self.owned {
            // SAFETY: allocated by `pin_late` for this guard alone.
            drop(unsafe { Box::from_raw(self.local as *mut Local) });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;

    struct Counted(Arc<AtomicUsize>);
    impl Retire for Counted {}
    impl Drop for Counted {
        fn drop(&mut self) {
            self.0.fetch_add(1, Relaxed);
        }
    }

    /// A thread that lets go of its pin has all that it retired freed by
    /// [`drain`], and is pinned again after it, which `drain` waits for in
    /// others for no longer than it is told.
    #[test]
    fn unpinned_it_can_free_what_it_retired() {
        let freed = Arc::new(AtomicUsize::new(0));
        let soon = || std::time::Instant::now() + std::time::Duration::from_secs(20);
        let mut g = pin();
        for _ in 0..1000 {
            // SAFETY: never shared.
            unsafe { g.defer_drop(Counted(freed.clone())) };
        }
        assert!(pinned());
        g.unpinned(|| {
            assert!(!pinned());
            assert!(drain(soon()));
        });
        assert_eq!(freed.load(Relaxed), 1000);
        assert!(pinned());
        drop(g);
        assert!(!pinned());

        let (is, over) = (std::sync::Barrier::new(2), std::sync::Barrier::new(2));
        std::thread::scope(|s| {
            s.spawn(|| {
                let _g = pin();
                is.wait();
                over.wait();
            });
            is.wait();
            // SAFETY: as above.
            unsafe { pin().defer_drop(Counted(freed.clone())) };
            assert!(!drain(std::time::Instant::now()));
            over.wait();
        });
        assert!(drain(soon()));
        assert_eq!(freed.load(Relaxed), 1001);
    }

    /// Threads alive at once never share a participant number, and a
    /// thread keeps its number across pins.
    #[test]
    fn live_threads_have_distinct_participants() {
        let barrier = Arc::new(std::sync::Barrier::new(8));
        let hs: Vec<_> = (0..8)
            .map(|_| {
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    let n = pin().participant();
                    // All eight hold their slots here at once.
                    barrier.wait();
                    assert_eq!(pin().participant(), n);
                    barrier.wait();
                    n
                })
            })
            .collect();
        let mut seen: Vec<usize> = hs.into_iter().map(|h| h.join().unwrap()).collect();
        seen.sort_unstable();
        seen.dedup();
        assert_eq!(seen.len(), 8);
    }

    /// A bag sealed after the epoch a flush read is not expired: the
    /// difference must not wrap and make it look ancient.
    #[test]
    fn a_bag_newer_than_the_global_epoch_is_not_expired() {
        let bag = |epoch| Bag {
            epoch,
            items: Items::new(),
        };
        assert!(!bag(8).expired(7));
        assert!(!bag(8).expired(8));
        assert!(!bag(8).expired(9));
        assert!(bag(8).expired(10));
        assert!(!two_behind(9, 7));
        assert!(two_behind(7, 9));
    }

    /// A thread that once retired a great many values at a go does not keep
    /// the vectors they waited in.
    #[test]
    fn a_burst_of_retirements_leaves_few_vectors() {
        let n = 100 * BAG_CAP;
        let dropped = Arc::new(AtomicUsize::new(0));
        let g = pin();
        for _ in 0..n {
            // SAFETY: nothing else has the value.
            unsafe { g.defer_drop(Counted(dropped.clone())) };
        }
        drop(g);
        while dropped.load(Relaxed) < n {
            pin().flush();
            std::thread::yield_now();
        }
        let g = pin();
        // SAFETY: only this thread touches `spare`, and nothing does now.
        let spare = unsafe { (*g.local().spare.get()).len() };
        assert!(spare <= SPARE_BAGS, "{spare} vectors kept");
    }

    #[test]
    fn nested_pins_write_the_slot_once() {
        let a = pin();
        let slot = a.local().slot;
        let w = slot.epoch.load(Relaxed);
        assert_eq!(w & 1, 1);
        {
            let _b = pin();
            assert_eq!(slot.epoch.load(Relaxed), w);
        }
        assert_eq!(
            slot.epoch.load(Relaxed),
            w,
            "still pinned by the outer guard"
        );
        drop(a);
        assert_eq!(slot.epoch.load(Relaxed), 0);
    }

    #[test]
    fn retired_values_are_freed_after_flushes() {
        let dropped = Arc::new(AtomicUsize::new(0));
        {
            let g = pin();
            for _ in 0..10 {
                // SAFETY: a fresh value nothing else refers to.
                unsafe { g.defer_drop(Counted(dropped.clone())) };
            }
            g.flush();
        }
        // Other tests may hold pins for a while: keep flushing.
        for _ in 0..100_000 {
            if dropped.load(Relaxed) == 10 {
                break;
            }
            pin().flush();
            std::thread::yield_now();
        }
        assert_eq!(dropped.load(Relaxed), 10);
    }

    /// A value retired while another thread is pinned is not freed until
    /// that thread unpins.
    #[test]
    fn a_pinned_reader_holds_retired_values() {
        let dropped = Arc::new(AtomicUsize::new(0));
        let (pinned_tx, pinned_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let reader = std::thread::spawn(move || {
            let _g = pin();
            pinned_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        });
        pinned_rx.recv().unwrap();
        let g = pin();
        // SAFETY: a fresh value nothing else refers to.
        unsafe { g.defer_drop(Counted(dropped.clone())) };
        drop(g);
        for _ in 0..100 {
            pin().flush();
        }
        assert_eq!(dropped.load(Relaxed), 0, "the reader may still see it");
        release_tx.send(()).unwrap();
        reader.join().unwrap();
        for _ in 0..100_000 {
            if dropped.load(Relaxed) == 1 {
                break;
            }
            pin().flush();
            std::thread::yield_now();
        }
        assert_eq!(dropped.load(Relaxed), 1);
    }

    /// What an exiting thread could not free is freed by a later flush on
    /// another thread, and its slot is reused.
    #[test]
    fn exited_threads_leave_orphans_and_slots() {
        let dropped = Arc::new(AtomicUsize::new(0));
        let d = dropped.clone();
        std::thread::spawn(move || {
            let g = pin();
            for _ in 0..5 {
                // SAFETY: a fresh value nothing else refers to.
                unsafe { g.defer_drop(Counted(d.clone())) };
            }
        })
        .join()
        .unwrap();
        for _ in 0..100_000 {
            if dropped.load(Relaxed) == 5 {
                break;
            }
            pin().flush();
            std::thread::yield_now();
        }
        assert_eq!(dropped.load(Relaxed), 5);
        let count = || {
            let mut n = 0;
            let mut p = SLOTS.load(Acquire);
            while !p.is_null() {
                n += 1;
                // SAFETY: slots are never freed, only reused.
                p = unsafe { &*p }.next.load(Relaxed);
            }
            n
        };
        let before = count();
        for _ in 0..50 {
            std::thread::spawn(|| drop(pin())).join().unwrap();
        }
        // Tests running alongside take slots too; without reuse this would
        // be 50 more.
        assert!(count() < before + 25, "slots of exited threads are reused");
    }

    /// A guard that a thread-local keeps past its thread's own state would
    /// be dropped through a dangling pointer, and unpin the thread that has
    /// the slot by then: the process ends instead, in every build.
    #[cfg(all(unix, not(miri)))]
    #[test]
    fn a_guard_that_outlives_its_threads_state_aborts() {
        use std::os::unix::process::ExitStatusExt;
        thread_local! {
            static KEPT: std::cell::RefCell<Option<Guard>> = const { std::cell::RefCell::new(None) };
        }
        const CHILD: &str = "OXICACHE_TEST_KEEP_A_GUARD";
        if std::env::var_os(CHILD).is_some() {
            // `KEPT` first, so that it is dropped after what `pin` makes.
            let _ =
                std::thread::spawn(|| KEPT.with(|k| drop(k.borrow_mut().replace(pin())))).join();
            return;
        }
        let name = "epoch::tests::a_guard_that_outlives_its_threads_state_aborts";
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", name, "--test-threads=1"])
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert_eq!(out.status.signal(), Some(libc::SIGABRT), "{out:?}");
    }

    /// Readers chase a pointer that a writer keeps replacing and retiring;
    /// a freed value would be seen as poisoned.
    #[test]
    fn stress_readers_never_see_a_freed_value() {
        const LIVE: u64 = 0x5afe;
        struct Boxed(*mut AtomicU64);
        // SAFETY: the pointee is an atomic, owned by whichever thread drops this.
        unsafe impl Send for Boxed {}
        impl Retire for Boxed {}
        impl Drop for Boxed {
            fn drop(&mut self) {
                // SAFETY: from `Box::into_raw`, and dropped once.
                let b = unsafe { Box::from_raw(self.0) };
                b.store(0xdead, Relaxed);
            }
        }
        let shared = Arc::new(AtomicPtr::new(Box::into_raw(Box::new(AtomicU64::new(
            LIVE,
        )))));
        let stop = Arc::new(AtomicBool::new(false));
        let readers: Vec<_> = (0..3)
            .map(|_| {
                let (shared, stop) = (shared.clone(), stop.clone());
                std::thread::spawn(move || {
                    while !stop.load(Relaxed) {
                        let g = pin();
                        let p = shared.load(Acquire);
                        for _ in 0..8 {
                            // SAFETY: retired values outlive the pin.
                            assert_eq!(unsafe { &*p }.load(Relaxed), LIVE);
                        }
                        // Readers move the epoch on too, so the writer
                        // also frees under advances it did not make.
                        g.flush();
                    }
                })
            })
            .collect();
        // Miri checks every interleaving it runs; a few thousand do.
        let rounds = if cfg!(miri) { 2_000 } else { 200_000 };
        for i in 0..rounds {
            let g = pin();
            let fresh = Box::into_raw(Box::new(AtomicU64::new(LIVE)));
            let old = shared.swap(fresh, AcqRel);
            // SAFETY: swapped out, so no thread pinning from now on sees it.
            unsafe { g.defer_drop(Boxed(old)) };
            if i % 16 == 0 {
                g.flush();
            }
        }
        stop.store(true, Relaxed);
        for r in readers {
            r.join().unwrap();
        }
        let g = pin();
        // SAFETY: the readers have exited.
        unsafe { g.defer_drop(Boxed(shared.load(Relaxed))) };
    }
}
