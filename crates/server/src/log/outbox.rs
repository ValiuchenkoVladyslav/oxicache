//! The keys a server has yet to write to the logs, in memory. No operation
//! waits for more than one of these locks, and a key that changes again before
//! it is sent is in here once.
//!
//! Keys are *fresh*, or *late* once the log was down while they were here:
//! fresh ones go first and as fast as they can, late ones after them and at a
//! limited rate, or every zone would lose that many keys at once when the log
//! is back.

use std::hash::{BuildHasher, Hasher};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::*};

use hashbrown::HashTable;
use parking_lot::{Mutex, MutexGuard};
use rapidhash::quality::RandomState;
use tokio::sync::Notify;

use super::entry;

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
/// What a key takes besides its bytes, about: a table doubles as it fills.
const ENTRY: usize = 8;
/// What was larger than this gives its memory back once it is empty.
const KEEP: usize = 16 << 10;
/// The most keys sent at once, and the most bytes of them: a broker takes messages
/// of 1 MiB if it is not told otherwise.
pub const MOST_KEYS: usize = 8192;
pub const MOST_BYTES: usize = 256 << 10;
/// How many full parts' worth of fresh keys are out at a time. They leave room for
/// as many new ones, so all of them at once would take twice the memory.
const OUT: usize = PARTS / 16;

/// A set of keys. They are not chosen by whoever knows how they are hashed.
#[derive(Default)]
struct Keys {
    /// One after the other, as [`entry::push`] writes them, and with those that
    /// were removed.
    bytes: Vec<u8>,
    /// How many bytes those that were removed take: at most half of them.
    gone: usize,
    /// Where each starts, by its hash.
    starts: HashTable<u32>,
}

impl Keys {
    fn len(&self) -> usize {
        self.starts.len()
    }

    /// The memory they take, about.
    fn size(&self) -> usize {
        self.bytes.len() + ENTRY * self.len()
    }

    fn has(&self, hash: u64, key: &[u8]) -> bool {
        let same = |&at: &u32| at_start(&self.bytes, at) == key;
        self.starts.find(hash, same).is_some()
    }

    /// Add `key`, which must not be here.
    fn add(&mut self, hash: u64, key: &[u8], hasher: &RandomState) {
        let Self { bytes, starts, .. } = self;
        let room = entry::len_of(key);
        if bytes.capacity() - bytes.len() < room {
            // Not twice as much: the cache would have that much less.
            bytes.reserve_exact(room.max(bytes.capacity() / 4).max(256));
        }
        let at = bytes.len() as u32;
        entry::push(bytes, key);
        starts.insert_unique(hash, at, |&at| hash_of(hasher, at_start(bytes, at)));
    }

    fn remove(&mut self, hash: u64, key: &[u8], hasher: &RandomState) {
        let Self { bytes, starts, .. } = self;
        let Ok(found) = starts.find_entry(hash, |&at| at_start(bytes, at) == key) else {
            return;
        };
        found.remove();
        self.gone += entry::len_of(key);
        if self.gone > self.bytes.len() / 2 {
            let mut left = Self::default();
            left.bytes.reserve_exact(self.bytes.len() - self.gone);
            for key in self.iter() {
                left.add(hash_of(hasher, key), key, hasher);
            }
            *self = left;
        }
    }

    fn iter(&self) -> impl Iterator<Item = &[u8]> {
        self.starts.iter().map(|&at| at_start(&self.bytes, at))
    }

    fn clear(&mut self) {
        if self.bytes.capacity() > KEEP {
            *self = Self::default();
        } else {
            self.bytes.clear();
            self.gone = 0;
            self.starts.clear();
        }
    }
}

/// The key that starts there.
fn at_start(bytes: &[u8], at: u32) -> &[u8] {
    entry::split(&bytes[at as usize..]).expect("a key").0
}

fn hash_of(hasher: &RandomState, key: &[u8]) -> u64 {
    let mut h = hasher.build_hasher();
    h.write(key);
    h.finish()
}

#[derive(Default)]
#[repr(align(64))]
struct Part(Mutex<Sets>);

#[derive(Default)]
struct Sets {
    /// By [`To`].
    fresh: [Keys; 2],
    late: [Keys; 2],
}

impl Sets {
    fn all(&self) -> impl Iterator<Item = &Keys> {
        self.fresh.iter().chain(&self.late)
    }

    fn len(&self) -> usize {
        self.all().map(Keys::len).sum()
    }

    /// Whether `key` would be more than `most` bytes of them. There is always room
    /// for one.
    fn full(&self, key: &[u8], most: usize) -> bool {
        let size: usize = self.all().map(Keys::size).sum();
        size > 0 && size + entry::len_of(key) + ENTRY > most
    }
}

pub struct Outbox {
    parts: Box<[Part]>,
    /// The most bytes a part holds.
    most: usize,
    hasher: RandomState,
    /// Whether the sender has to look: set by whoever has something for it.
    work: AtomicBool,
    sender: Notify,
    dropped: AtomicU64,
    /// Keys that are out in a [`Taken`].
    in_flight: AtomicUsize,
    /// By [`To`]: the part to [`take`](Self::take) from first.
    first: [AtomicUsize; 2],
}

impl Outbox {
    /// Holding `bytes` of keys at the most, about.
    pub fn new(bytes: usize) -> Self {
        Self {
            parts: (0..PARTS).map(|_| Part::default()).collect(),
            // Where a key starts is a `u32`.
            most: (bytes / PARTS).min(u32::MAX as usize),
            hasher: RandomState::new(),
            work: AtomicBool::new(false),
            sender: Notify::new(),
            dropped: AtomicU64::new(0),
            in_flight: AtomicUsize::new(0),
            first: Default::default(),
        }
    }

    /// The hash of `key`, and the part that it belongs in.
    fn part(&self, key: &[u8]) -> (u64, MutexGuard<'_, Sets>) {
        let hash = hash_of(&self.hasher, key);
        // Not the bits the tables go by.
        let part = &self.parts[(hash >> 40) as usize % PARTS];
        (hash, part.0.lock())
    }

    /// The most bytes that a part holds before it takes no more keys for `to`.
    fn most(&self, to: To) -> usize {
        match to {
            To::General => self.most,
            // Half is for updates alone: a fill that is lost costs less.
            To::Zone => self.most / 2,
        }
    }

    /// Have `key` written to `to`; dropped, and counted, if there is no room.
    pub fn put(&self, to: To, key: &[u8]) {
        let (hash, mut sets) = self.part(key);
        if sets.fresh[to as usize].has(hash, key) {
            return;
        }
        if sets.full(key, self.most(to)) {
            // One that is here is written all the same, late as it is.
            if !sets.late[to as usize].has(hash, key) {
                self.dropped.fetch_add(1, Relaxed);
            }
            return;
        }
        // It is a new one now.
        sets.late[to as usize].remove(hash, key, &self.hasher);
        sets.fresh[to as usize].add(hash, key, &self.hasher);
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
    /// which has to [`look`](Self::look) and [`take`](Self::take) after it.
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

    /// Take the fresh keys for `to`. If they are too many to be out at once,
    /// [`arrived`](Self::arrived) returns again for the others.
    pub fn take(&self, to: To) -> Taken<'_> {
        let mut taken = self.taken(to);
        let first = &self.first[to as usize];
        let start = first.load(Relaxed);
        for at in (start..start + PARTS).map(|at| at % PARTS) {
            if taken.keys.len() > OUT * self.most {
                first.store(at, Relaxed);
                self.wake();
                break;
            }
            taken.take(&mut self.parts[at].0.lock().fresh[to as usize]);
        }
        taken
    }

    /// Take `least` late keys for `to` or, as a part is taken whole, more; fewer
    /// only if there are no more.
    pub fn take_late(&self, to: To, least: usize) -> Taken<'_> {
        let mut taken = self.taken(to);
        let mut n = 0;
        for part in &self.parts {
            if n >= least {
                break;
            }
            n += taken.take(&mut part.0.lock().late[to as usize]);
        }
        taken
    }

    fn taken(&self, to: To) -> Taken<'_> {
        Taken {
            outbox: self,
            to,
            keys: Vec::new(),
            start: 0,
            given: (0, 0),
        }
    }

    /// These were taken and could not be written: they are late.
    fn put_back(&self, to: To, keys: &[u8]) {
        for key in entry::keys(keys) {
            let (hash, mut sets) = self.part(key);
            let has = |keys: &[Keys; 2]| keys[to as usize].has(hash, key);
            if has(&sets.fresh) || has(&sets.late) {
                // Written once is enough.
            } else if sets.full(key, self.most(to)) {
                self.dropped.fetch_add(1, Relaxed);
            } else {
                sets.late[to as usize].add(hash, key, &self.hasher);
            }
            // With the part still locked, for `len`.
            self.in_flight.fetch_sub(1, Relaxed);
        }
    }

    /// The log was down until now: all that is here is late.
    pub fn grow_late(&self) {
        for part in &self.parts {
            let Sets { fresh, late } = &mut *part.0.lock();
            for (fresh, late) in fresh.iter_mut().zip(late) {
                if late.len() == 0 {
                    late.clear();
                    std::mem::swap(fresh, late);
                    continue;
                }
                for key in fresh.iter() {
                    let hash = hash_of(&self.hasher, key);
                    if !late.has(hash, key) {
                        late.add(hash, key, &self.hasher);
                    }
                }
                fresh.clear();
            }
        }
    }

    /// Keys not written yet, those being written included.
    pub fn len(&self) -> usize {
        // All at once: one that is put back into a part already counted would be
        // in neither number.
        let parts: Vec<_> = self.parts.iter().map(|p| p.0.lock()).collect();
        let held: usize = parts.iter().map(|sets| sets.len()).sum();
        held + self.in_flight.load(Relaxed)
    }

    /// Keys dropped since the start for want of room.
    pub fn dropped(&self) -> u64 {
        self.dropped.load(Relaxed)
    }
}

/// Keys on their way to the log. Those it is dropped with were not written, and
/// are back in the outbox as late ones.
pub struct Taken<'a> {
    outbox: &'a Outbox,
    to: To,
    /// As [`entry::push`] writes them.
    keys: Vec<u8>,
    /// Where those begin that are not written yet.
    start: usize,
    /// What [`next`](Self::next) gave: how many bytes, and how many keys.
    given: (usize, usize),
}

impl Taken<'_> {
    /// Take all of `keys`: how many.
    fn take(&mut self, keys: &mut Keys) -> usize {
        let n = keys.len();
        // Counted before they are gone from there, for `Outbox::len`.
        self.outbox.in_flight.fetch_add(n, Relaxed);
        keys.iter().for_each(|key| entry::push(&mut self.keys, key));
        keys.clear();
        n
    }

    /// The log they are for.
    pub fn to(&self) -> To {
        self.to
    }

    pub fn is_empty(&self) -> bool {
        self.start == self.keys.len()
    }

    /// The next to write, as [`entry::keys`] reads them: `most` of them or fewer,
    /// and as many as may be sent at once.
    pub fn next(&mut self, most: usize) -> &[u8] {
        let rest = &self.keys[self.start..];
        let (mut len, mut n) = (0, 0);
        for key in entry::keys(rest).take(most.min(MOST_KEYS)) {
            let more = len + entry::len_of(key);
            if more > MOST_BYTES {
                break;
            }
            (len, n) = (more, n + 1);
        }
        self.given = (len, n);
        &rest[..len]
    }

    /// What [`next`](Self::next) gave was written: how many keys that were.
    pub fn written(&mut self) -> usize {
        let (len, n) = std::mem::take(&mut self.given);
        self.start += len;
        self.outbox.in_flight.fetch_sub(n, Relaxed);
        n
    }
}

impl Drop for Taken<'_> {
    fn drop(&mut self) {
        self.outbox.put_back(self.to, &self.keys[self.start..]);
    }
}

const _: () = assert!(size_of::<u16>() + oxicache_core::MAX_KEY <= MOST_BYTES);

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    fn key(i: usize) -> Vec<u8> {
        format!("key {i}").into_bytes()
    }

    /// Write all of `t`, and say what it was.
    fn write(mut t: Taken<'_>) -> Vec<Vec<u8>> {
        let mut v = Vec::new();
        while !t.is_empty() {
            let before = v.len();
            v.extend(entry::keys(t.next(100)).map(<[u8]>::to_vec));
            assert_eq!(t.written(), v.len() - before);
        }
        v.sort_unstable();
        v
    }

    fn write_late(o: &Outbox, to: To) -> Vec<Vec<u8>> {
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

    /// Who waits until all is written must not miss a key that could not be.
    #[test]
    fn one_that_is_put_back_is_counted_all_along() {
        let o = Outbox::new(1 << 20);
        let first = |k: &Vec<u8>| ((hash_of(&o.hasher, k) >> 40) as usize).is_multiple_of(PARTS);
        o.put(To::General, &(0..).map(key).find(first).unwrap());
        let done = AtomicBool::new(false);
        std::thread::scope(|s| {
            s.spawn(|| {
                while !done.load(Relaxed) {
                    drop(o.take(To::General));
                    drop(o.take_late(To::General, 1));
                }
            });
            let missed = (0..20_000).filter(|_| o.len() == 0).count();
            done.store(true, Relaxed);
            assert_eq!(missed, 0);
        });
    }

    #[test]
    fn repeats_are_one_entry_of_each_log() {
        let o = Outbox::new(1 << 20);
        for i in 0..1000 {
            o.put(To::General, &key(i % 250));
            o.put(To::Zone, &key(i % 10));
        }
        assert_eq!(o.len(), 260);
        let mut want: Vec<_> = (0..250).map(key).collect();
        want.sort_unstable();
        assert_eq!(write(o.take(To::General)), want);
        assert_eq!(write(o.take(To::Zone)).len(), 10);
        assert_eq!((o.len(), o.dropped()), (0, 0));
        // After that it is an entry again.
        o.put(To::General, &key(0));
        assert_eq!(write(o.take(To::General)), [key(0)]);
    }

    #[test]
    fn what_was_here_while_the_log_was_down_is_late() {
        let o = Outbox::new(1 << 20);
        for i in 0..100 {
            o.put(To::General, &key(i));
        }
        let mut sent = o.take(To::General);
        assert_eq!(o.len(), 100, "those being sent count");
        let written: HashSet<_> = entry::keys(sent.next(40)).map(<[u8]>::to_vec).collect();
        assert_eq!((written.len(), sent.written()), (40, 40));
        for i in 100..110 {
            o.put(To::General, &key(i));
        }
        // Asked for, but not written.
        sent.next(10);
        drop(sent);
        o.grow_late();
        assert_eq!(o.len(), 70);
        assert!(write(o.take(To::General)).is_empty());
        // Changed again since, one of them is new.
        o.put(To::General, &key(105));
        assert_eq!(o.len(), 70);
        assert_eq!(write(o.take(To::General)), [key(105)]);
        // And another is, until the log is lost once more.
        o.put(To::General, &key(106));
        o.put(To::General, &key(110));
        o.grow_late();
        let late: HashSet<_> = write_late(&o, To::General).into_iter().collect();
        assert_eq!(late.len(), 70);
        assert!(late.contains(&key(106)) && late.contains(&key(110)));
        assert!(!late.contains(&key(105)) && late.is_disjoint(&written));
        assert_eq!(o.len(), 0);
    }

    #[test]
    fn past_the_limit_the_new_ones_are_dropped() {
        let bytes = 64 << 10;
        let o = Outbox::new(bytes);
        let most = bytes / (entry::len_of(&key(1000)) + ENTRY);
        for i in 1000..1000 + 2 * most {
            o.put(To::General, &key(i));
        }
        let kept = o.len();
        assert!(kept <= most && kept > most * 9 / 10, "{kept} of {most}");
        assert_eq!(o.dropped() as usize, 2 * most - kept);
        // What is there already takes no more room, nor is it lost.
        let dropped = o.dropped();
        o.grow_late();
        let late = write_late(&o, To::General);
        for key in &late {
            o.put(To::General, key);
            o.put(To::General, key);
        }
        o.grow_late();
        late.iter().for_each(|key| o.put(To::General, key));
        assert_eq!((o.len(), o.dropped()), (kept, dropped));

        // Fills do not take the room of updates.
        let o = Outbox::new(bytes);
        for i in 1000..1000 + 2 * most {
            o.put(To::Zone, &key(i));
        }
        let fills = o.len();
        assert!(fills <= most / 2 && fills > most * 4 / 10, "{fills}");
        for i in 1000..1000 + 2 * most {
            o.put(To::General, &key(i));
        }
        assert_eq!(o.len(), kept);
    }

    /// Brokers may take nothing for long while they are there otherwise.
    #[test]
    fn keys_that_are_late_again_and_again_take_no_more_room() {
        let o = Outbox::new(256 << 10);
        // Of these many are not changed again.
        (0..500).for_each(|i| o.put(To::General, &key(i)));
        for _ in 0..1000 {
            o.grow_late();
            (0..100).for_each(|i| o.put(To::General, &key(i)));
            drop(o.take(To::General));
        }
        (500..1000).for_each(|i| o.put(To::General, &key(i)));
        assert_eq!((o.len(), o.dropped()), (1000, 0));
        o.grow_late();
        let late: HashSet<_> = write_late(&o, To::General).into_iter().collect();
        assert_eq!(late, (0..1000).map(key).collect());
    }

    /// What is being written takes memory as well, for as long as the brokers take.
    #[test]
    fn what_is_out_leaves_little_room_for_more() {
        let o = Outbox::new(1 << 20);
        let fill = |round: usize| {
            for i in 0..50_000 {
                o.put(To::General, &key(round * 50_000 + i));
            }
        };
        fill(0);
        let full = o.len();
        let first: HashSet<_> = o
            .parts
            .iter()
            .flat_map(|p| {
                let fresh = &p.0.lock().fresh[To::General as usize];
                fresh.iter().map(<[u8]>::to_vec).collect::<Vec<_>>()
            })
            .collect();
        let out = o.take(To::General);
        fill(1);
        assert!(o.len() < full * 5 / 4, "{} of {full}", o.len());
        // And every part has its turn, though those before it fill again.
        let mut written = HashSet::from_iter(write(out));
        for round in 2..2 + PARTS / OUT {
            written.extend(write(o.take(To::General)));
            fill(round);
        }
        assert!(first.is_subset(&written));
    }

    /// The brokers did not take them, and more came in meanwhile.
    #[test]
    fn fills_that_are_put_back_leave_the_room_of_updates() {
        let bytes = 256 << 10;
        let o = Outbox::new(bytes);
        (0..20_000).for_each(|i| o.put(To::Zone, &key(i)));
        let (out, before) = (o.take(To::Zone), o.len());
        (20_000..40_000).for_each(|i| o.put(To::Zone, &key(i)));
        drop(out);
        assert!(o.len() <= before, "{} of {before}", o.len());
        let dropped = o.dropped();
        // Half of what there is room for, or some part may get too many.
        let updates = bytes / 4 / (entry::len_of(&key(10_000)) + ENTRY);
        (0..updates).for_each(|i| o.put(To::General, &key(i)));
        assert_eq!(o.dropped(), dropped);
    }

    /// Small as it may be, and long as the keys are.
    #[test]
    fn the_longest_keys_fit() {
        let long = |i: u8| vec![i; oxicache_core::MAX_KEY];
        let o = Outbox::new(1);
        o.put(To::General, &long(0));
        assert_eq!(write(o.take(To::General)), [long(0)]);

        let o = Outbox::new(64 << 20);
        (0..10).for_each(|i| o.put(To::General, &long(i)));
        let mut t = o.take(To::General);
        let mut sent = 0;
        while !t.is_empty() {
            assert!(t.next(usize::MAX).len() <= MOST_BYTES);
            sent += t.written();
        }
        assert_eq!(sent, 10);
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
                s.spawn(move || (0..n).for_each(|i| o.put(To::General, &key(t * n + i))));
            }
            sender.join().unwrap()
        });
        assert_eq!(got.into_iter().collect::<HashSet<_>>().len(), 4 * n);
    }
}
