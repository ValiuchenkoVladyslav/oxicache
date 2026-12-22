//! Counters: adding to and subtracting from an integer a key holds.
//!
//! A counter is an ordinary value, the MessagePack integer the clients store
//! and read, whose first byte says that it is one. So nothing marks an entry
//! as a counter to a client, and any such value can be counted on from.
//!
//! Readers take no lock, so a write replaces an entry rather than change
//! what they may be reading. A counter is written over and over, so it is
//! the exception: the first increment makes an entry that keeps the number
//! in a word of its own ([`Entry::counter`]), the next ones store to that
//! word, and a reader makes the MessagePack of what it loads.

use super::{Entry, Guard, Retired, Shard, TooLarge, deadline};

/// Most bytes a counter's entry holds for its value: the number, and up to 7
/// to align it.
pub(crate) const MAX_VALUE: usize = 15;

/// An integer in MessagePack: at most its type, then 64 bits.
#[derive(Clone, Copy)]
pub struct Encoded {
    bytes: [u8; 9],
    len: u8,
}

impl std::ops::Deref for Encoded {
    type Target = [u8];
    #[inline]
    fn deref(&self) -> &[u8] {
        &self.bytes[..usize::from(self.len)]
    }
}

/// Why a key was not added to or subtracted from. It is left as it was.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum IncrError {
    #[error("the key holds a value that is not an integer of 64 bits, signed")]
    NotAnInteger,
    #[error("the result does not fit in 64 bits, signed")]
    Overflow,
    #[error(transparent)]
    TooLarge(#[from] TooLarge),
}

/// The integer `value` is in MessagePack, in whichever of its forms; `None`
/// if it is anything else, or past `i64`.
fn decode(value: &[u8]) -> Option<i64> {
    let (&tag, rest) = value.split_first()?;
    Some(match (tag, rest) {
        (0x00..=0x7f | 0xe0..=0xff, []) => i64::from(tag as i8),
        (0xcc, &[a]) => i64::from(a),
        (0xcd, &[a, b]) => i64::from(u16::from_be_bytes([a, b])),
        (0xce, _) => i64::from(u32::from_be_bytes(rest.try_into().ok()?)),
        (0xcf, _) => i64::try_from(u64::from_be_bytes(rest.try_into().ok()?)).ok()?,
        (0xd0, &[a]) => i64::from(a as i8),
        (0xd1, &[a, b]) => i64::from(i16::from_be_bytes([a, b])),
        (0xd2, _) => i64::from(i32::from_be_bytes(rest.try_into().ok()?)),
        (0xd3, _) => i64::from_be_bytes(rest.try_into().ok()?),
        _ => return None,
    })
}

/// `n` in MessagePack's shortest form, as the clients write it.
pub(super) fn encode(n: i64) -> Encoded {
    let (tag, len) = match n {
        -32..=0x7f => (n as u8, 0),
        0x80..=0xff => (0xcc, 1),
        0x100..=0xffff => (0xcd, 2),
        0x1_0000..=0xffff_ffff => (0xce, 4),
        0x1_0000_0000.. => (0xcf, 8),
        -0x80..=-33 => (0xd0, 1),
        -0x8000..=-0x81 => (0xd1, 2),
        -0x8000_0000..=-0x8001 => (0xd2, 4),
        _ => (0xd3, 8),
    };
    let mut bytes = [0; 9];
    bytes[0] = tag;
    // The number's last `len` bytes, then zeros.
    bytes[1..].copy_from_slice(&((n as u64) << (64 - 8 * len.max(1))).to_be_bytes());
    Encoded {
        bytes,
        len: len as u8 + 1,
    }
}

/// [`i64::checked_add`] for an INCR, [`i64::checked_sub`] for a DECR.
pub(crate) type Apply = fn(i64, i64) -> Option<i64>;

impl Shard {
    /// Replace the integer under `key` by what `apply` makes of it and `by`,
    /// in one hold of the mutex: the result. A live entry keeps its deadline
    /// and its early refresh window; an absent or expired one counts as 0,
    /// and the entry made for it gets a TTL of `ttl_ms` (0 for none).
    pub fn incr(
        &self,
        hash: u64,
        key: &[u8],
        (apply, by): (Apply, i64),
        ttl_ms: u64,
        now: impl FnOnce() -> u64,
        guard: &Guard,
    ) -> Result<(i64, Retired), IncrError> {
        let mut q = self.q.lock();
        let now = now();
        let live = self.index.get(hash, key, guard);
        let live = live.filter(|e| !e.expired(now));
        if let Some(e) = &live
            && let Some(old) = e.number()
        {
            let new = apply(old, by).ok_or(IncrError::Overflow)?;
            e.set_number(new);
            // All that `put` does for an overwrite of the same size.
            q.leases.cancel(hash);
            q.since_purge = q.since_purge.saturating_add(1);
            e.touch();
            return Ok((new, Retired::default()));
        }
        let (old, deadline, early) = match live {
            Some(e) => (
                decode(&e.value()).ok_or(IncrError::NotAnInteger)?,
                e.deadline(),
                e.early_code(),
            ),
            None => (0, deadline(ttl_ms, || now), 0),
        };
        let new = apply(old, by).ok_or(IncrError::Overflow)?;
        let entry = Entry::counter(key, new, hash, deadline, early);
        let cx = self.cx(deadline != 0, || now, guard);
        self.put(&mut q, entry, &cx);
        self.warm_tails(&q, guard);
        Ok((new, self.take(&mut q)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Cache, Leased, Ttl, epoch};

    /// Every length's bounds, and what each is in MessagePack.
    #[test]
    fn integers_as_messagepack() {
        for (n, bytes) in [
            (0, &[0x00][..]),
            (127, &[0x7f]),
            (128, &[0xcc, 0x80]),
            (255, &[0xcc, 0xff]),
            (256, &[0xcd, 1, 0]),
            (65_535, &[0xcd, 0xff, 0xff]),
            (65_536, &[0xce, 0, 1, 0, 0]),
            (0xffff_ffff, &[0xce, 0xff, 0xff, 0xff, 0xff]),
            (0x1_0000_0000, &[0xcf, 0, 0, 0, 1, 0, 0, 0, 0]),
            (
                i64::MAX,
                &[0xcf, 0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff],
            ),
            (-1, &[0xff]),
            (-32, &[0xe0]),
            (-33, &[0xd0, 0xdf]),
            (-128, &[0xd0, 0x80]),
            (-129, &[0xd1, 0xff, 0x7f]),
            (-32_768, &[0xd1, 0x80, 0]),
            (-32_769, &[0xd2, 0xff, 0xff, 0x7f, 0xff]),
            (-0x8000_0000, &[0xd2, 0x80, 0, 0, 0]),
            (
                -0x8000_0001,
                &[0xd3, 0xff, 0xff, 0xff, 0xff, 0x7f, 0xff, 0xff, 0xff],
            ),
            (i64::MIN, &[0xd3, 0x80, 0, 0, 0, 0, 0, 0, 0]),
        ] {
            assert_eq!(*encode(n), *bytes, "{n}");
            assert_eq!(decode(bytes), Some(n));
            assert_eq!(decode(&bytes[..bytes.len() - 1]), None, "{n} cut short");
            assert_eq!(decode(&[bytes, &[0]].concat()), None, "{n} and more");
        }
        // Forms longer than need be are integers too.
        assert_eq!(decode(&[0xd0, 5]), Some(5));
        assert_eq!(decode(&[0xd1, 0, 5]), Some(5));
        assert_eq!(decode(&[0xcf, 0, 0, 0, 0, 0, 0, 0, 5]), Some(5));
    }

    #[test]
    fn counts_up_and_down_from_nothing() {
        let c = Cache::for_tests(1 << 20, 1);
        assert_eq!(c.incr(b"k", 5, 0), Ok(5));
        assert_eq!(c.incr(b"k", 300, 0), Ok(305));
        assert_eq!(c.incr(b"k", -306, 0), Ok(-1));
        assert_eq!(c.incr(b"k", 0, 0), Ok(-1));
        assert_eq!(c.get(b"k").unwrap().value(), [0xff]);
        assert_eq!(c.len(), 1);
        c.set(b"k", &[7]).unwrap();
        assert_eq!(c.incr(b"k", 1, 0), Ok(8), "a value a client stored");
    }

    #[test]
    fn decr_subtracts() {
        let c = Cache::for_tests(1 << 20, 1);
        assert_eq!(c.decr(b"k", 2, 1_000), Ok(-2));
        assert_eq!(c.decr(b"k", -5, 0), Ok(3));
        assert!(c.ttl(b"k").unwrap().is_some(), "its TTL is kept");
        // The one number that has no negative.
        assert_eq!(c.decr(b"k", i64::MIN, 0), Err(IncrError::Overflow));
        assert_eq!(c.decr(b"k", 4, 0), Ok(-1));
        assert_eq!(c.decr(b"k", i64::MIN, 0), Ok(i64::MAX));
        c.set(b"k", b"\xa15").unwrap();
        assert_eq!(c.decr(b"k", 1, 0), Err(IncrError::NotAnInteger));
    }

    /// The TTL is the first increment's: a window that ends when it said.
    #[test]
    fn a_ttl_is_given_once_and_kept() {
        let c = Cache::for_tests(1 << 20, 1);
        assert_eq!(c.incr(b"k", 1, 1_000), Ok(1));
        c.advance(600);
        assert_eq!(c.incr(b"k", 1, 1_000), Ok(2));
        assert!(c.ttl(b"k").unwrap().unwrap().get() <= 400);
        c.advance(500);
        assert_eq!(c.get(b"k").map(|_| ()), None);
        assert_eq!(c.incr(b"k", 1, 0), Ok(1), "an expired counter is none");
        assert_eq!(c.ttl(b"k"), Some(None));
        assert_eq!(c.incr(b"k", 1, 1_000), Ok(2));
        assert_eq!(c.ttl(b"k"), Some(None), "nor is one given to a live key");
        // An early refresh window is kept as the TTL is.
        c.set_ex(b"e", &[1], Ttl::with_early(60_000, 8)).unwrap();
        let early = c.get(b"e").unwrap().early();
        assert_ne!(early, 0);
        assert_eq!(c.incr(b"e", 1, 0), Ok(2));
        assert_eq!(c.get(b"e").unwrap().early(), early);
    }

    #[test]
    fn what_cannot_be_added_to_is_left_alone() {
        let c = Cache::for_tests(1 << 20, 1);
        for value in [
            &b""[..],
            b"\xa15",                           // the string "5"
            &[0xcb, 0x40, 0, 0, 0, 0, 0, 0, 0], // 2.0
            &[0xc0],                            // nil
            &[0xc1, 1, 0, 0, 0, 0x10, 5],       // LZ4
            &[0xd5, 1, 0, 0],                   // a rate limit bucket
            &[0xcf, 0x80, 0, 0, 0, 0, 0, 0, 0], // 2^63
        ] {
            c.set(b"k", value).unwrap();
            assert_eq!(c.incr(b"k", 1, 0), Err(IncrError::NotAnInteger));
            assert_eq!(c.get(b"k").unwrap().value(), value);
        }
        assert_eq!(c.incr(b"n", i64::MAX, 0), Ok(i64::MAX));
        assert_eq!(c.incr(b"n", 1, 0), Err(IncrError::Overflow));
        assert_eq!(c.incr(b"n", i64::MIN, 0), Ok(-1));
        assert_eq!(c.incr(b"n", i64::MIN, 0), Err(IncrError::Overflow));
        assert_eq!(c.incr(b"n", 0, 0), Ok(-1));
        let long = vec![0; 2 << 20];
        assert!(matches!(c.incr(&long, 1, 0), Err(IncrError::TooLarge(_))));
    }

    /// An increment is a write, so it cancels a lease; a refused one is not.
    #[test]
    fn a_lease_is_cancelled() {
        let c = Cache::for_tests(1 << 20, 1);
        let lease = |key: &[u8]| match c.lease_get_in(key, 10_000, &epoch::pin()) {
            Leased::Won(token) => token,
            _ => panic!("no lease"),
        };
        let token = lease(b"k");
        assert_eq!(c.incr(b"k", 1, 0), Ok(1));
        assert_eq!(c.lease_set(token, b"k", &[9], 0), Ok(false));
        assert_eq!(c.incr(b"k", 1, 0), Ok(2));
    }

    /// From the second increment on a counter's entry stays where it is,
    /// whatever its key's length and however long its value gets.
    #[test]
    fn a_counter_is_changed_in_place() {
        let c = Cache::for_tests(1 << 20, 1);
        for klen in 1..=40 {
            let key = vec![b'k'; klen];
            assert_eq!(c.incr(&key, 1, 0), Ok(1));
            let first = c.get(&key).unwrap();
            let used = c.used_bytes();
            for n in [127, 128, -1, 70_000, i64::MAX, i64::MIN, 0] {
                let old = c.incr(&key, 0, 0).unwrap();
                // Back to 0 in two steps: `i64::MIN` has no negative.
                c.incr(&key, -(old / 2), 0).unwrap();
                assert_eq!(c.incr(&key, -(old - old / 2), 0), Ok(0));
                assert_eq!(c.incr(&key, n, 0), Ok(n));
                let now = c.get(&key).unwrap();
                assert!(Entry::ptr_eq(&first, &now));
                assert_eq!(now.value(), *encode(n), "{n}");
                assert_eq!(now.key(), key);
            }
            assert_eq!(c.used_bytes(), used);
        }
        // A SET makes an ordinary entry again.
        c.set(b"k", b"\xa15").unwrap();
        assert_eq!(c.incr(b"k", 1, 0), Err(IncrError::NotAnInteger));
    }

    /// A reader sees a number that was there, never parts of two.
    #[test]
    fn a_reader_sees_whole_numbers() {
        let c = Cache::for_tests(1 << 20, 1);
        // Every byte changes on each step, and the length with it.
        const A: i64 = 0x0102_0304_0506_0708;
        c.incr(b"key", 5, 0).unwrap();
        std::thread::scope(|s| {
            let w = s.spawn(|| {
                for _ in 0..20_000 {
                    c.incr(b"key", A, 0).unwrap();
                    c.decr(b"key", A, 0).unwrap();
                }
            });
            while !w.is_finished() {
                let n = decode(&c.get(b"key").unwrap().value());
                assert!(n == Some(5) || n == Some(5 + A), "{n:?}");
            }
        });
    }

    #[test]
    fn none_is_lost_between_threads() {
        let c = Cache::for_tests(1 << 20, 4);
        std::thread::scope(|s| {
            for _ in 0..4 {
                s.spawn(|| {
                    for _ in 0..5_000 {
                        c.incr(b"k", 1, 60_000).unwrap();
                    }
                });
            }
        });
        assert_eq!(c.incr(b"k", 0, 0), Ok(20_000));
    }
}
