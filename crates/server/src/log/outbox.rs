//! The entries a server has yet to write to the logs, in memory. No operation
//! waits for more than one of these locks, and a key that changes again before
//! its entry is sent is in here once.
//!
//! Entries are *fresh*, or *late* once the log was down while they were here:
//! fresh ones go first and as fast as they can, late ones after them and at a
//! limited rate, or every zone would lose that many keys at once when the log
//! is back.

use std::collections::HashSet;
use std::hash::{BuildHasherDefault, Hasher};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::*};

use parking_lot::Mutex;
use tokio::sync::Notify;

/// The hashes are hashes already.
#[derive(Default)]
struct Id(u64);

impl Hasher for Id {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, _: &[u8]) {
        unreachable!("only u64 keys")
    }

    fn write_u64(&mut self, n: u64) {
        self.0 = n;
    }
}

type Set = HashSet<u64, BuildHasherDefault<Id>>;

/// The logs that take entries of keys.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum To {
    General,
    Zone,
}

impl To {
    pub const ALL: [Self; 2] = [Self::General, Self::Zone];
}

/// Parts with a lock each, for the workers not to wait for one another.
const PARTS: usize = 64;
/// What an entry takes in one of these sets, about: they double as they fill,
/// so it is 10 to 20 bytes.
const ENTRY: usize = 16;
/// A set that was larger than this gives its memory back once it is empty.
const KEEP: usize = 1024;

#[derive(Default)]
#[repr(align(64))]
struct Part(Mutex<Sets>);

#[derive(Default)]
struct Sets {
    /// By [`To`].
    fresh: [Set; 2],
    late: [Set; 2],
}

impl Sets {
    fn len(&self) -> usize {
        self.fresh.iter().chain(&self.late).map(Set::len).sum()
    }
}

pub struct Outbox {
    parts: Box<[Part]>,
    /// The most entries a part holds.
    most: usize,
    /// Whether the sender has to look: set by whoever has something for it.
    work: AtomicBool,
    sender: Notify,
    dropped: AtomicU64,
    /// Entries that are out in a [`Taken`].
    in_flight: AtomicUsize,
}

impl Outbox {
    /// Holding `bytes` of entries at the most, about.
    pub fn new(bytes: usize) -> Self {
        Self {
            parts: (0..PARTS).map(|_| Part::default()).collect(),
            most: (bytes / ENTRY / PARTS).max(1),
            work: AtomicBool::new(false),
            sender: Notify::new(),
            dropped: AtomicU64::new(0),
            in_flight: AtomicUsize::new(0),
        }
    }

    /// Have `hash` written to `to`; dropped, and counted, if there is no room.
    #[inline]
    pub fn put(&self, to: To, hash: u64) {
        // Not the bits the sets go by, nor the cache's shards.
        let part = &self.parts[(hash >> 40) as usize % PARTS];
        let mut sets = part.0.lock();
        if sets.fresh[to as usize].contains(&hash) {
            return;
        }
        // It is a new entry now.
        if !sets.late[to as usize].remove(&hash) && sets.len() >= self.most {
            drop(sets);
            self.dropped.fetch_add(1, Relaxed);
            return;
        }
        sets.fresh[to as usize].insert(hash);
        drop(sets);
        self.wake();
    }

    /// Have the sender look for work.
    #[inline]
    fn wake(&self) {
        // Relaxed: whoever finds it set has the sender still to clear it, and
        // to lock every part after that.
        if !self.work.load(Relaxed) && !self.work.swap(true, AcqRel) {
            self.sender.notify_one();
        }
    }

    /// Wait until something came in since the last call. For the one sender,
    /// which has to [take](Self::take) all there is after it.
    pub async fn arrived(&self) {
        while !self.work.load(Relaxed) {
            self.sender.notified().await;
        }
    }

    /// What comes in from here on is to wake the sender again.
    pub fn look(&self) {
        // Relaxed: whoever puts something in a part after it was emptied has
        // locked it after the sender, and sees this.
        self.work.store(false, Relaxed);
    }

    /// Take all the fresh entries for `to`.
    pub fn take(&self, to: To) -> Taken<'_> {
        let mut hashes = Vec::new();
        for part in &self.parts {
            // Counted before they are gone from here, for `len`.
            let set = &mut part.0.lock().fresh[to as usize];
            self.in_flight.fetch_add(set.len(), Relaxed);
            hashes.extend(set.drain());
            shrink(set);
        }
        self.taken(to, hashes)
    }

    /// Take `least` late entries for `to` or, as a part is taken whole, more; fewer
    /// only if there are no more.
    pub fn take_late(&self, to: To, least: usize) -> Taken<'_> {
        let mut hashes = Vec::new();
        for part in &self.parts {
            if hashes.len() >= least {
                break;
            }
            let set = &mut part.0.lock().late[to as usize];
            self.in_flight.fetch_add(set.len(), Relaxed);
            hashes.extend(set.drain());
            shrink(set);
        }
        self.taken(to, hashes)
    }

    fn taken(&self, to: To, hashes: Vec<u64>) -> Taken<'_> {
        Taken {
            outbox: self,
            to,
            hashes,
        }
    }

    /// These were taken and could not be written: they are late.
    fn put_back(&self, to: To, hashes: &[u64]) {
        for &hash in hashes {
            let mut sets = self.parts[(hash >> 40) as usize % PARTS].0.lock();
            if sets.fresh[to as usize].contains(&hash) {
                continue;
            }
            if sets.len() >= self.most {
                self.dropped.fetch_add(1, Relaxed);
                continue;
            }
            sets.late[to as usize].insert(hash);
        }
        self.in_flight.fetch_sub(hashes.len(), Relaxed);
    }

    /// The log was down until now: all that is here is late.
    pub fn grow_late(&self) {
        for part in &self.parts {
            let Sets { fresh, late } = &mut *part.0.lock();
            for (fresh, late) in fresh.iter_mut().zip(late) {
                if late.is_empty() {
                    std::mem::swap(fresh, late);
                } else {
                    late.extend(fresh.drain());
                    shrink(fresh);
                }
            }
        }
    }

    /// Entries not written yet, those being written included.
    pub fn len(&self) -> usize {
        let held: usize = self.parts.iter().map(|p| p.0.lock().len()).sum();
        held + self.in_flight.load(Relaxed)
    }

    /// Entries dropped since the start for want of room.
    pub fn dropped(&self) -> u64 {
        self.dropped.load(Relaxed)
    }
}

/// Entries on their way to the log. Those it is dropped with were not written,
/// and are back in the outbox as late ones.
pub struct Taken<'a> {
    outbox: &'a Outbox,
    to: To,
    hashes: Vec<u64>,
}

impl Taken<'_> {
    /// The log they are for.
    pub fn to(&self) -> To {
        self.to
    }

    pub fn is_empty(&self) -> bool {
        self.hashes.is_empty()
    }

    /// The next to write, `most` of them or fewer.
    pub fn next(&self, most: usize) -> &[u64] {
        &self.hashes[self.hashes.len().saturating_sub(most)..]
    }

    /// The `n` that [`next`](Self::next) gave were written.
    pub fn written(&mut self, n: usize) {
        self.hashes.truncate(self.hashes.len() - n);
        self.outbox.in_flight.fetch_sub(n, Relaxed);
    }
}

impl Drop for Taken<'_> {
    fn drop(&mut self) {
        self.outbox.put_back(self.to, &self.hashes);
    }
}

fn shrink(set: &mut Set) {
    if set.capacity() > KEEP {
        *set = Set::default();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// As the cache's hashes are: any bit may be set.
    fn hash(i: u64) -> u64 {
        (i + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15)
    }

    /// Write all of `t`, and say what it was.
    fn write(mut t: Taken<'_>) -> Vec<u64> {
        let mut v = Vec::new();
        while !t.is_empty() {
            let n = t.next(100).len();
            v.extend_from_slice(t.next(100));
            t.written(n);
        }
        v.sort_unstable();
        v
    }

    fn write_late(o: &Outbox, to: To) -> Vec<u64> {
        let mut v = Vec::new();
        loop {
            let t = o.take_late(to, 10);
            if t.is_empty() {
                return v;
            }
            let part = write(t);
            assert!(part.len() >= 10 || o.len() == 0);
            v.extend(part);
        }
    }

    #[test]
    fn repeats_are_one_entry_of_each_log() {
        let o = Outbox::new(1 << 20);
        for i in 0..1000 {
            o.put(To::General, hash(i % 250));
            o.put(To::Zone, hash(i % 10));
        }
        assert_eq!(o.len(), 260);
        let mut want: Vec<u64> = (0..250).map(hash).collect();
        want.sort_unstable();
        assert_eq!(write(o.take(To::General)), want);
        assert_eq!(write(o.take(To::Zone)).len(), 10);
        assert_eq!((o.len(), o.dropped()), (0, 0));
        // After that it is an entry again.
        o.put(To::General, hash(0));
        assert_eq!(write(o.take(To::General)), [hash(0)]);
    }

    #[test]
    fn what_was_here_while_the_log_was_down_is_late() {
        let o = Outbox::new(1 << 20);
        for i in 0..100 {
            o.put(To::General, hash(i));
        }
        let mut sent = o.take(To::General);
        assert_eq!(o.len(), 100, "those being sent count");
        let written = sent.next(40).to_vec();
        assert_eq!(written.len(), 40);
        sent.written(40);
        for i in 100..110 {
            o.put(To::General, hash(i));
        }
        drop(sent);
        o.grow_late();
        assert_eq!(o.len(), 70);
        assert!(write(o.take(To::General)).is_empty());
        // Changed again since, one of them is new.
        o.put(To::General, hash(105));
        assert_eq!(o.len(), 70);
        assert_eq!(write(o.take(To::General)), [hash(105)]);
        let late = write_late(&o, To::General);
        assert_eq!(late.len(), 69);
        assert!(!late.contains(&hash(105)));
        assert!(written.iter().all(|h| !late.contains(h)));
        assert_eq!(o.len(), 0);
    }

    #[test]
    fn past_the_limit_the_new_ones_are_dropped() {
        let o = Outbox::new(64 << 10);
        let most = (64 << 10) / ENTRY as u64;
        for i in 0..2 * most {
            o.put(To::General, hash(i));
        }
        let kept = o.len() as u64;
        assert!(kept <= most && kept > most * 9 / 10, "{kept} of {most}");
        assert_eq!(o.dropped(), 2 * most - kept);
        // What is there already takes no more room.
        let dropped = o.dropped();
        for h in write(o.take(To::General)) {
            o.put(To::General, h);
            o.put(To::General, h);
        }
        assert_eq!(o.dropped(), dropped);
    }

    #[test]
    fn nothing_is_lost_between_threads() {
        let o = Outbox::new(64 << 20);
        let n = 20_000;
        let got = std::thread::scope(|s| {
            let sender = s.spawn(|| {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .build()
                    .unwrap();
                rt.block_on(async {
                    let mut got = Vec::new();
                    while got.len() < 4 * n {
                        o.arrived().await;
                        o.look();
                        got.extend(write(o.take(To::General)));
                    }
                    got
                })
            });
            for t in 0..4 {
                let o = &o;
                s.spawn(move || (0..n).for_each(|i| o.put(To::General, hash((t * n + i) as u64))));
            }
            sender.join().unwrap()
        });
        assert_eq!(got.into_iter().collect::<HashSet<_>>().len(), 4 * n);
    }
}
