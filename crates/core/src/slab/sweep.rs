//! Emptying the whole slab, a unit at a time in address order, each unit
//! given back to the kernel before the next is begun: how a cache written
//! to a file at shutdown ([`Cache::save`](crate::Cache::save)) leaves memory
//! as fast as the file (which may be memory too) grows.
//!
//! Every span is evacuated at once, so what is freed meanwhile is parked
//! rather than handed out again. A unit that something else still holds a
//! chunk of stays, for [`maintain`](super::maintain) to deal with as with
//! any evacuation.

use parking_lot::MutexGuard;

use super::*;

pub(crate) struct Sweep {
    /// Held throughout: nobody else ends these evacuations.
    ev: MutexGuard<'static, Evacuations>,
    rest: Mutex<Rest>,
}

/// What no thread has begun yet, both by ascending address and taken from
/// the end.
struct Rest {
    units: Vec<usize>,
    /// The chunks that were free at the start, taken off the classes'
    /// lists: finding a unit's among all of them there would take a walk
    /// over the lists for each unit.
    parked: Vec<usize>,
}

/// A unit being emptied by one thread.
pub(crate) struct Unit {
    at: usize,
    /// Its free chunks that are on no list.
    parked: Vec<usize>,
}

/// The spans of the unit at `at`.
fn spans_of(at: usize) -> std::ops::Range<usize> {
    let first = span_of(at);
    first..first + (unit() >> SPAN_SHIFT)
}

impl Sweep {
    pub fn new() -> Self {
        flush_thread_cache();
        let ev = EVACUATIONS.lock();
        let all = 0..PAGES.lock().next >> SPAN_SHIFT;
        let evacuating = |s: &usize| span(*s).evac.load(Relaxed);
        let fresh: Vec<usize> = all
            .clone()
            .filter(|s| !evacuating(s) && span(*s).carved.load(Relaxed) != 0)
            .collect();
        for &s in &fresh {
            span(s).evac.store(true, Relaxed);
        }
        EVACUATING.fetch_add(fresh.len(), Relaxed);
        {
            // As in `evacuate`: nothing is carved in them after this.
            let mut pages = PAGES.lock();
            for &s in &fresh {
                pages.relist_span(s);
            }
        }
        // Sized up front: grown, it would be copied, at twice the memory.
        let listed_now = |c: &Mutex<Class>| {
            let c = c.lock();
            c.free.len() + c.parked.len()
        };
        let mut parked = Vec::with_capacity(CENTRAL.iter().map(listed_now).sum());
        for (class, list) in CENTRAL.iter().enumerate() {
            let size = class_size(class);
            let mut list = list.lock();
            for p in std::mem::take(&mut list.free) {
                if in_evacuating(p) {
                    listed(size).fetch_sub(size, Relaxed);
                    parked.push(p);
                } else {
                    list.free.push(p);
                }
            }
            parked.append(&mut std::mem::take(&mut list.parked));
        }
        parked.sort_unstable();
        let mut units: Vec<usize> = all
            .filter(evacuating)
            .map(|s| unit_start(span_base(s)))
            .collect();
        units.dedup();
        Self {
            ev,
            rest: Mutex::new(Rest { units, parked }),
        }
    }

    /// The next unit to empty, for the calling thread alone.
    pub fn next(&self) -> Option<Unit> {
        let mut rest = self.rest.lock();
        let at = rest.units.pop()?;
        let from = rest.parked.partition_point(|&p| p < at);
        let parked = rest.parked.split_off(from);
        Some(Unit { at, parked })
    }

    /// Done with `unit`: if nothing lives in it any more, it goes back to
    /// the kernel.
    pub fn finish(&self, unit: Unit) {
        let Unit { at, parked } = unit;
        let mut pages = PAGES.lock();
        // A span that had no chunks at the start is not evacuating, and may
        // have been carved since.
        let empty =
            |s| emptied(s) && (span(s).evac.load(Relaxed) || span(s).carved.load(Relaxed) == 0);
        if !spans_of(at).all(empty) {
            drop(pages);
            for p in parked {
                CENTRAL[class_at(p)].lock().parked.push(p);
            }
            return;
        }
        // Chunks others freed since the start are on their classes' lists.
        let mut classes = [0u64; CLASSES / 64];
        for s in spans_of(at) {
            each_chunk_in(s, |p| {
                let c = class_at(p);
                classes[c / 64] |= 1 << (c % 64);
            });
        }
        for (w, mut x) in classes.into_iter().enumerate() {
            while x != 0 {
                let class = w * 64 + x.trailing_zeros() as usize;
                x &= x - 1;
                let parked = &mut CENTRAL[class].lock().parked;
                parked.retain(|&p| unit_start(p) != at);
            }
        }
        for s in spans_of(at) {
            let m = span(s);
            for w in starts(s) {
                w.store(0, Relaxed);
            }
            CARVED.fetch_sub(m.carved.swap(0, Relaxed) as usize, Relaxed);
            m.free.store(0, Relaxed);
            if m.evac.swap(false, Relaxed) {
                EVACUATING.fetch_sub(1, Relaxed);
            }
        }
        let extents: Vec<(usize, usize)> = pages
            .by_addr
            .range(at + 1..=at + super::unit())
            .map(|(&end, &len)| (end - len, len))
            .collect();
        for (a, len) in extents {
            pages.remove(a, len);
        }
        // Neither pool nor cold: nobody's but ours, so not under the lock.
        drop(pages);
        decommit(at, super::unit());
        let mut pages = PAGES.lock();
        pages.draining.retain(|&(h, _)| h != at);
        unit_head(at).drain.store(false, Relaxed);
        pages.cold.insert(at);
        MAPPED.fetch_sub(super::unit(), Relaxed);
    }
}

impl Drop for Sweep {
    /// The spans that could not be emptied are ordinary evacuations now.
    fn drop(&mut self) {
        let tick = self.ev.tick;
        let all = 0..PAGES.lock().next >> SPAN_SHIFT;
        self.ev.spans = all
            .filter(|&s| span(s).evac.load(Relaxed))
            .map(|s| (s, tick))
            .collect();
    }
}

impl Unit {
    /// Call `f` with each chunk of the unit an entry may live in.
    pub fn each_in_use(&self, mut f: impl FnMut(usize)) {
        for s in spans_of(self.at).filter(|&s| span(s).evac.load(Relaxed)) {
            each_chunk_in(s, |p| {
                if in_use(p) {
                    f(p);
                }
            });
        }
    }

    /// Take back a chunk of this unit: [`free`](super::free), without its
    /// class's lock.
    pub fn free(&mut self, p: usize) {
        debug_assert!(!in_use(p) && unit_start(p) == self.at);
        let size = class_size(class_at(p)) as u32;
        span(span_of(p)).free.fetch_add(size, Relaxed);
        self.parked.push(p);
    }
}
