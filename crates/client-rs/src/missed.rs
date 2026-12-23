//! What servers have missed: the keys of sets, deletes, expires and persists
//! that one was not there for, or did not confirm. It may still hold the value
//! from before, and another zone may have copied that, so once it answers those
//! keys are deleted in every zone (`Inner::replay` in `src/route.rs`), and the
//! next read fills them again.
//!
//! The list is in memory, once per key and server, and up to [`MISSED_MAX`]
//! large. What is past that, and what a client had when it ended, is left to
//! the TTL of the entries.
//!
//! The TypeScript client's `src/missed.ts` does the same.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Instant;

use crate::ring;
use crate::route::Ticket;

/// The most the list takes, in bytes: several 100 000 keys.
pub(crate) const MISSED_MAX: usize = 32 << 20;

/// What a key takes besides itself, about.
const KEY_SIZE: usize = 96;

/// The most keys and bytes of them that are deleted with one request.
const CHUNK_KEYS: usize = 4096;
const CHUNK_SIZE: usize = 1 << 20;

/// When something was asked, by the number of the last change before it.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Stamp(u32);

/// The numbers changes have: 31 bits, and then from 0 again.
const NUMBERS: u32 = u32::MAX >> 1;
/// How many of the last changes are kept, each at the place its key's hash
/// gives it. A multiple of the number of `Turns`, so that whoever has a key's
/// turn is the only one to write to its place.
const PLACES: usize = 1024;

/// What this client changed last: for what it does behind a caller's back not to
/// undo what was asked since.
pub(crate) struct Changes {
    last: AtomicU32,
    /// The hash of the key above its number, and in the lowest bit whether that
    /// replaced the value. 0 for none.
    places: Box<[AtomicU64]>,
}

impl Default for Changes {
    fn default() -> Self {
        Self {
            last: AtomicU32::new(0),
            places: (0..PLACES).map(|_| AtomicU64::new(0)).collect(),
        }
    }
}

impl Changes {
    pub(crate) fn now(&self) -> Stamp {
        Stamp(self.last.load(Relaxed) & NUMBERS)
    }

    /// `key` is being changed: `replaced` if nothing is left of its old value.
    pub(crate) fn changed(&self, key: &[u8], replaced: bool) -> Stamp {
        let number = self.last.fetch_add(1, Relaxed).wrapping_add(1) & NUMBERS;
        let hash = ring::hash(key);
        let change = u64::from(hash) << 32 | u64::from(number) << 1 | u64::from(replaced);
        self.places[hash as usize % PLACES].store(change, Relaxed);
        Stamp(number)
    }

    /// The last change at the place of `key`: whether it is one of that key,
    /// whether it came after `since`, and whether it replaced the value.
    fn at(&self, key: &[u8], since: Stamp) -> (bool, bool, bool) {
        let hash = ring::hash(key);
        let change = self.places[hash as usize % PLACES].load(Relaxed);
        let after = (change as u32 >> 1).wrapping_sub(since.0) & NUMBERS;
        (
            (change >> 32) as u32 == hash,
            change != 0 && after != 0 && after <= NUMBERS / 2,
            change & 1 == 1,
        )
    }

    /// Whether `key` was surely not changed since. (`false` as well if another
    /// at its place was.)
    pub(crate) fn is_same(&self, key: &[u8], since: Stamp) -> bool {
        !self.at(key, since).1
    }

    /// Whether `key` was surely set or deleted since. (`false` as well if
    /// another took its place after it.)
    pub(crate) fn is_replaced(&self, key: &[u8], since: Stamp) -> bool {
        self.at(key, since) == (true, true, true)
    }
}

/// How a server missed a key.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Miss {
    /// It was a copy that was to go, as the home zone changed the key: that zone
    /// is not to lose what it has.
    pub(crate) copy: bool,
    pub(crate) since: Stamp,
    /// When the value that was set has run out in the zones that have it, if it
    /// does: there is nothing to delete there from then on.
    pub(crate) until: Option<Instant>,
}

impl Miss {
    pub(crate) fn new(copy: bool, since: Stamp) -> Self {
        Self {
            copy,
            since,
            until: None,
        }
    }
}

/// The keys servers have missed, by the name of the server.
#[derive(Default)]
pub(crate) struct Missed(Mutex<List>);

#[derive(Default)]
struct List {
    servers: HashMap<Box<str>, Server>,
    size: usize,
    /// Whether it was said that no more fit, since they last did.
    full: bool,
}

#[derive(Default)]
struct Server {
    keys: HashMap<Box<[u8]>, Miss>,
    /// Whether a task is at them.
    replaying: bool,
    /// What `flush` is to wait for until that has tried.
    tickets: Vec<Arc<Ticket>>,
}

/// Some of what a server missed, taken off its list.
pub(crate) type Chunk = Vec<(Box<[u8]>, Miss)>;

fn size(key: &[u8]) -> usize {
    key.len() + KEY_SIZE
}

impl Missed {
    fn list(&self) -> MutexGuard<'_, List> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// `server` missed `key`. The last way it did is the one that counts.
    pub(crate) fn add(&self, server: &str, key: &[u8], miss: Miss) {
        let mut list = self.list();
        let list = &mut *list;
        if let Some(known) = list
            .servers
            .get_mut(server)
            .and_then(|s| s.keys.get_mut(key))
        {
            *known = miss;
            return;
        }
        if list.size + size(key) > MISSED_MAX {
            if !std::mem::replace(&mut list.full, true) {
                #[cfg(feature = "tracing")]
                tracing::warn!(
                    server,
                    "too many missed changes to remember: the rest is left to its TTL"
                );
            }
            return;
        }
        list.size += size(key);
        let server = match list.servers.get_mut(server) {
            Some(server) => server,
            None => list.servers.entry(server.into()).or_default(),
        };
        server.keys.insert(key.into(), miss);
    }

    /// Put back what could not be deleted after all, unless it was missed anew.
    pub(crate) fn put_back(&self, server: &str, keys: Chunk) {
        for (key, miss) in keys {
            let known = {
                let list = self.list();
                let server = list.servers.get(server);
                server.is_some_and(|s| s.keys.contains_key(&key))
            };
            if !known {
                self.add(server, &key, miss);
            }
        }
    }

    /// How many keys `server` missed.
    pub(crate) fn len(&self, server: &str) -> usize {
        self.list().servers.get(server).map_or(0, |s| s.keys.len())
    }

    /// Whether a task is to be started for what `server` missed: there is
    /// something, and none is at it. The one that is, or will be, holds `ticket`
    /// until it has tried.
    pub(crate) fn begin(&self, server: &str, ticket: &Arc<Ticket>) -> bool {
        let mut list = self.list();
        let Some(server) = list.servers.get_mut(server) else {
            return false;
        };
        if server.keys.is_empty() {
            return false;
        }
        server.tickets.push(ticket.clone());
        !std::mem::replace(&mut server.replaying, true)
    }

    /// What `flush` waits for until the task from [`begin`](Self::begin), which
    /// asks, has tried.
    pub(crate) fn tickets(&self, server: &str) -> Vec<Arc<Ticket>> {
        let mut list = self.list();
        let of = list.servers.get_mut(server);
        of.map_or_else(Vec::new, |of| std::mem::take(&mut of.tickets))
    }

    /// Take some off the list of `server`; `None` if nothing is left. Then, if
    /// it is the task from [`begin`](Self::begin) that asks, it is over.
    pub(crate) fn take(&self, server: &str, task: bool) -> Option<Chunk> {
        let mut list = self.list();
        let list = &mut *list;
        let of = list.servers.get_mut(server)?;
        let (mut keys, mut bytes) = (Vec::new(), 0);
        for (key, miss) in of.keys.extract_if(|_, _| true) {
            bytes += key.len();
            list.size -= size(&key);
            keys.push((key, miss));
            if keys.len() == CHUNK_KEYS || bytes >= CHUNK_SIZE {
                break;
            }
        }
        list.full &= keys.is_empty();
        if !keys.is_empty() {
            return Some(keys);
        }
        if task {
            of.replaying = false;
        }
        if !of.replaying {
            list.servers.remove(server);
        }
        None
    }

    /// The task from [`begin`](Self::begin) gives up on what is left.
    pub(crate) fn end(&self, server: &str) {
        let tickets = self.list().servers.get_mut(server).map(|of| {
            of.replaying = false;
            std::mem::take(&mut of.tickets)
        });
        // With the list unlocked: `flush` may be waiting for them.
        drop(tickets);
    }

    /// The servers that missed something.
    pub(crate) fn servers(&self) -> Vec<Box<str>> {
        self.list().servers.keys().cloned().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn miss(changes: &Changes) -> Miss {
        Miss::new(false, changes.now())
    }

    #[test]
    fn a_change_is_told_from_those_before_and_after_it() {
        let changes = Changes::default();
        let start = changes.now();
        assert!(changes.is_same(b"k", start));
        let set = changes.changed(b"k", true);
        assert!(!changes.is_same(b"k", start));
        assert!(changes.is_replaced(b"k", start));
        assert!(changes.is_same(b"k", set) && !changes.is_replaced(b"k", set));
        // An expire leaves the value.
        changes.changed(b"k", false);
        assert!(!changes.is_same(b"k", set) && !changes.is_replaced(b"k", set));
        // Another key at the same place leaves it open what became of this one.
        let place = |key: &str| ring::hash(key.as_bytes()) as usize % PLACES;
        let mut keys = (0..).map(|i| format!("k{i}"));
        let other = keys.find(|k| place(k) == place("k")).unwrap();
        let before = changes.now();
        changes.changed(b"k", true);
        changes.changed(other.as_bytes(), true);
        assert!(!changes.is_same(b"k", before) && !changes.is_replaced(b"k", before));
    }

    #[test]
    fn the_numbers_of_changes_go_round() {
        let changes = Changes::default();
        changes.last.store(NUMBERS - 1, Relaxed);
        let before = changes.changed(b"k", true);
        let after = changes.changed(b"k", true);
        assert_eq!((before.0, after.0), (NUMBERS, 0));
        assert!(changes.is_replaced(b"k", before));
        assert!(changes.is_same(b"k", after));
    }

    #[test]
    fn a_key_is_on_the_list_once() {
        let (missed, changes) = (Missed::default(), Changes::default());
        for _ in 0..3 {
            missed.add("s", b"k", miss(&changes));
        }
        missed.add("t", b"k", miss(&changes));
        assert_eq!(missed.list().size, 2 * size(b"k"));
        let chunk = missed.take("s", false).unwrap();
        assert_eq!(chunk.len(), 1);
        assert!(missed.take("s", false).is_none());
        assert_eq!(missed.servers(), ["t".into()]);
        missed.put_back("s", chunk);
        assert_eq!(missed.take("s", false).unwrap().len(), 1);
    }

    #[test]
    fn the_list_has_a_limit() {
        let (missed, changes) = (Missed::default(), Changes::default());
        let long = vec![b'x'; MISSED_MAX / 4];
        for i in 0..9 {
            missed.add("s", &[&long[..], &[i]].concat(), miss(&changes));
        }
        let list = |f: fn(&List) -> usize| f(&missed.list());
        assert_eq!(list(|l| l.servers["s"].keys.len()), 3);
        assert!(list(|l| l.size) <= MISSED_MAX);
        // There is room again once some were dealt with.
        let mut taken = 0;
        while let Some(chunk) = missed.take("s", false) {
            taken += chunk.len();
        }
        assert_eq!((taken, list(|l| l.size)), (3, 0));
        missed.add("s", b"k", miss(&changes));
        assert_eq!(list(|l| l.servers["s"].keys.len()), 1);
    }
}
