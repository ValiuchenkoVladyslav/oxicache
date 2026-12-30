//! Leases: who refills a missing key, and whether a refill may still land.
//!
//! The scheme of Facebook's memcache ("Scaling Memcache at Facebook", NSDI
//! 2013, section 3.2.1), as memcached's meta protocol also has it. A read
//! that misses may ask for a lease: the first is granted one, a token, and
//! is expected to recompute the value and write it back with that token;
//! the readers that miss while the lease is out are told to retry shortly
//! instead, so one of them recomputes rather than all. A write or delete
//! of the key in the meantime cancels the lease, and a write back with a
//! cancelled (or expired) token is refused: a holder slow enough to have
//! read the old data before an invalidation cannot put it back after it.
//!
//! The table lives in the shard's mutex, beside the queues, so a write
//! back is checked and stored in one hold of it, and every write and
//! delete of the shard cancels in the same hold: a table no
//! lease was ever asked of costs a write one test for null, an empty one a
//! length test more. A lease is kept by the key's hash, with the key
//! to tell the rare two keys that share one apart. What the table holds is
//! bounded by a share of the shard's budget (see [`Leases::grant`]), past
//! which a lease is not granted and the read is a plain miss.

use std::collections::HashMap;
use std::hash::{BuildHasher, BuildHasherDefault, Hasher};

/// The longest a lease lasts: a holder that dies leaves the key's other
/// readers waiting at most this long.
pub const MAX_LEASE_MS: u64 = 3_600_000;

/// What a lease costs the table besides its key: the map slot, the box
/// header and the bookkeeping, about.
const OVERHEAD: usize = 64;

/// The table's least room for leases, in bytes, however small the shard.
const MIN_ROOM: usize = 64 << 10;

/// Tables below this many leases are never swept.
const MIN_SWEEP: usize = 64;

/// The keys are hashes already (see `spread`); hashing them again would
/// only cost.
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

struct Held {
    token: u64,
    /// Clock readings at which it was granted and at which it lapses.
    granted: u64,
    deadline: u64,
    key: Box<[u8]>,
}

impl Held {
    fn cost(&self) -> usize {
        self.key.len() + OVERHEAD
    }
}

/// What a read that missed is told.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Grant {
    /// Granted: refill the key with this token.
    Won(u64),
    /// Another reader holds the lease: ask again in this many ms.
    Wait(u32),
    /// No lease to be had (the table is full, or another key with the same
    /// hash holds one): a plain miss.
    None,
}

/// A shard's leases. In a box, made for the first: most caches grant none,
/// and the shard's writes go by what lies around this in its mutex.
pub struct Leases(Option<Box<Table>>);

struct Table {
    map: HashMap<u64, Held, BuildHasherDefault<Id>>,
    /// What the leases held cost, by [`Held::cost`].
    bytes: usize,
    /// The token the next lease gets.
    next: u64,
    /// The size at which the next grant first drops the lapsed leases.
    sweep_at: usize,
}

impl Leases {
    pub const fn new() -> Self {
        Self(None)
    }

    /// Cancel the lease on `hash`, if any: the key was written or deleted,
    /// so a refill computed before that must not land.
    #[inline(always)]
    pub fn cancel(&mut self, hash: u64) {
        if let Some(t) = &mut self.0
            && !t.map.is_empty()
        {
            t.cancel(hash);
        }
    }

    /// Cancel every lease.
    pub fn cancel_all(&mut self) {
        if let Some(t) = &mut self.0 {
            // Not the tokens' count: one given out before must not name a lease
            // to come.
            t.map = HashMap::default();
            t.bytes = 0;
            t.sweep_at = MIN_SWEEP;
        }
    }

    /// Whether `key` has a lease out at `now`.
    pub fn held(&self, hash: u64, key: &[u8], now: u64) -> bool {
        self.0.as_ref().is_some_and(|t| t.held(hash, key, now))
    }

    /// A lease on `key` for `ms` (clamped to 1..=[`MAX_LEASE_MS`]), unless
    /// one is out. A reader told to wait is told how long the lease has
    /// been out, at least 1 ms and at most what is left of it: a refill
    /// that has taken this long so far may well take as long again, and the
    /// waits of a reader that keeps asking double, as a backoff's would.
    ///
    /// The table holds at most `capacity / 64` bytes (at least 64 KiB) of
    /// leases, keys included; past that, after dropping the lapsed ones, no
    /// lease is granted.
    pub fn grant(&mut self, hash: u64, key: &[u8], now: u64, ms: u64, capacity: usize) -> Grant {
        let table = self.0.get_or_insert_with(|| Box::new(Table::new()));
        table.grant(hash, key, now, ms, capacity)
    }

    /// Take back the lease `token` names on `key`: whether it was still
    /// out at `now`. A lease that was not is left alone: it is someone
    /// else's, or lapsed, which the next grant or sweep sees to.
    pub fn redeem(&mut self, hash: u64, key: &[u8], token: u64, now: u64) -> bool {
        self.0
            .as_mut()
            .is_some_and(|t| t.redeem(hash, key, token, now))
    }

    /// Leases out, lapsed ones included until a sweep.
    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.0.as_ref().map_or(0, |t| t.map.len())
    }

    /// What the leases held cost.
    #[cfg(test)]
    fn bytes(&self) -> usize {
        self.0.as_ref().map_or(0, |t| t.bytes)
    }
}

impl Table {
    fn new() -> Self {
        // Each `RandomState` draws its own keys, so each shard starts its
        // tokens somewhere else, and a token from before a restart does not
        // name a lease of the new process.
        let next = std::collections::hash_map::RandomState::new().hash_one(0u64);
        Self {
            map: HashMap::default(),
            bytes: 0,
            next,
            sweep_at: MIN_SWEEP,
        }
    }

    #[cold]
    #[inline(never)]
    fn cancel(&mut self, hash: u64) {
        if let Some(h) = self.map.remove(&hash) {
            self.bytes -= h.cost();
        }
    }

    fn held(&self, hash: u64, key: &[u8], now: u64) -> bool {
        self.map
            .get(&hash)
            .is_some_and(|h| h.deadline > now && *h.key == *key)
    }

    fn grant(&mut self, hash: u64, key: &[u8], now: u64, ms: u64, capacity: usize) -> Grant {
        if let Some(h) = self.map.get(&hash)
            && h.deadline > now
        {
            if *h.key != *key {
                return Grant::None;
            }
            // `now` is read before the shard's lock is taken, so a reader
            // can come in with a reading older than the grant it finds.
            let wait = now.saturating_sub(h.granted).clamp(1, h.deadline - now);
            return Grant::Wait(u32::try_from(wait).unwrap_or(u32::MAX));
        }
        self.cancel(hash);
        let cost = key.len() + OVERHEAD;
        let room = (capacity / 64).max(MIN_ROOM);
        if self.map.len() >= self.sweep_at || self.bytes + cost > room {
            self.sweep(now);
            if self.bytes + cost > room {
                return Grant::None;
            }
        }
        let token = self.token();
        self.map.insert(
            hash,
            Held {
                token,
                granted: now,
                deadline: now + ms.clamp(1, MAX_LEASE_MS),
                key: key.into(),
            },
        );
        self.bytes += cost;
        Grant::Won(token)
    }

    fn redeem(&mut self, hash: u64, key: &[u8], token: u64, now: u64) -> bool {
        match self.map.get(&hash) {
            Some(h) if h.token == token && h.deadline > now && *h.key == *key => {
                self.cancel(hash);
                true
            }
            _ => false,
        }
    }

    fn token(&mut self) -> u64 {
        // Zero is never a token, so a client can use it for "none".
        if self.next == 0 {
            self.next = 1;
        }
        let t = self.next;
        self.next = self.next.wrapping_add(1);
        t
    }

    /// Drop the lapsed leases, and put the next sweep at twice the size
    /// left, so sweeps cost the grants a constant amount each.
    fn sweep(&mut self, now: u64) {
        self.map.retain(|_, h| h.deadline > now);
        self.bytes = self.map.values().map(Held::cost).sum();
        self.sweep_at = (self.map.len() * 2).max(MIN_SWEEP);
        if self.map.capacity() > 4 * self.sweep_at {
            self.map.shrink_to(self.sweep_at);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn won(g: Grant) -> u64 {
        let Grant::Won(token) = g else {
            panic!("{g:?}")
        };
        token
    }

    #[test]
    fn first_wins_the_rest_wait() {
        let mut l = Leases::new();
        let t = won(l.grant(7, b"k", 100, 1000, 1 << 20));
        assert_ne!(t, 0);
        // Waits grow with the time the lease has been out, from 1 ms.
        assert_eq!(l.grant(7, b"k", 100, 1000, 1 << 20), Grant::Wait(1));
        assert_eq!(l.grant(7, b"k", 140, 1000, 1 << 20), Grant::Wait(40));
        // ...and never past what is left of it.
        assert_eq!(l.grant(7, b"k", 1090, 1000, 1 << 20), Grant::Wait(10));
        // A key sharing the hash gets no lease.
        assert_eq!(l.grant(7, b"j", 140, 1000, 1 << 20), Grant::None);
        assert!(l.held(7, b"k", 1099) && !l.held(7, b"k", 1100));
        // Lapsed: the next reader wins a new one, and the old token is void.
        let u = won(l.grant(7, b"k", 1100, 1000, 1 << 20));
        assert_ne!(t, u);
        assert!(!l.redeem(7, b"k", t, 1100));
        assert!(!l.redeem(7, b"j", u, 1100));
        assert!(l.redeem(7, b"k", u, 1100));
        assert!(!l.redeem(7, b"k", u, 1100), "once");
        assert_eq!(l.len(), 0);
    }

    /// A reader whose clock reading predates the grant it finds (read
    /// before the lock, which the winner took first) waits the least, not
    /// the whole lease.
    #[test]
    fn a_reading_older_than_the_grant_waits_one_ms() {
        let mut l = Leases::new();
        assert!(matches!(
            l.grant(7, b"k", 105, 3_600_000, 1 << 20),
            Grant::Won(_)
        ));
        assert_eq!(l.grant(7, b"k", 104, 3_600_000, 1 << 20), Grant::Wait(1));
    }

    #[test]
    fn cancel_voids_the_token() {
        let mut l = Leases::new();
        let t = won(l.grant(1, b"a", 1, 1000, 1 << 20));
        l.cancel(1);
        assert!(!l.redeem(1, b"a", t, 2));
        assert!(matches!(l.grant(1, b"a", 2, 1000, 1 << 20), Grant::Won(_)));
        assert_eq!(l.bytes(), 1 + OVERHEAD);
    }

    #[test]
    fn all_are_cancelled_at_once() {
        let mut l = Leases::new();
        l.cancel_all();
        let old: Vec<u64> = (0..100)
            .map(|h| won(l.grant(h, b"k", 1, 1000, 1 << 20)))
            .collect();
        l.cancel_all();
        assert_eq!((l.len(), l.bytes()), (0, 0));
        for (h, &token) in (0..).zip(&old) {
            assert!(!l.redeem(h, b"k", token, 2));
            assert!(!old.contains(&won(l.grant(h, b"k", 2, 1000, 1 << 20))));
        }
    }

    #[test]
    fn expired_lease_is_not_redeemed() {
        let mut l = Leases::new();
        let t = won(l.grant(1, b"a", 1, 10, 1 << 20));
        assert!(!l.redeem(1, b"a", t, 11));
        // A lease of 0 ms lasts 1.
        won(l.grant(2, b"b", 1, 0, 1 << 20));
        assert!(l.held(2, b"b", 1) && !l.held(2, b"b", 2));
    }

    #[test]
    fn the_table_is_bounded_and_swept() {
        let mut l = Leases::new();
        let key = [0u8; 1000];
        let mut granted = 0;
        for h in 0..1000 {
            if let Grant::Won(_) = l.grant(h, &key, 1, 10, 0) {
                granted += 1;
            }
        }
        // 64 KiB of room at least, ~1 KiB each.
        assert_eq!(granted, MIN_ROOM / (key.len() + OVERHEAD));
        assert!(l.bytes() <= MIN_ROOM);
        assert_eq!(l.grant(5000, &key, 5, 10, 0), Grant::None);
        // Once they lapse, the room is there again.
        assert!(matches!(l.grant(5000, &key, 11, 10, 0), Grant::Won(_)));
        assert_eq!(l.len(), 1);
        assert_eq!(l.bytes(), key.len() + OVERHEAD);
    }

    #[test]
    fn many_small_leases_are_swept_as_they_lapse() {
        let mut l = Leases::new();
        for i in 0..100_000u64 {
            l.grant(i, b"k", i, 5, 1 << 30);
        }
        assert!(l.len() < 1000, "{} leases kept", l.len());
    }
}
