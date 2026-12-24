//! Rate limits: token buckets kept as GCRA keeps them, one number each, the
//! *theoretical arrival time* (TAT) at which the bucket is full again.
//!
//! A bucket of `capacity` tokens that gets one back every `refill` lets a
//! request through while taking a token leaves the TAT at most
//! `capacity * refill` ahead of now ("virtual scheduling",
//! <https://en.wikipedia.org/wiki/Generic_cell_rate_algorithm>). A TAT that
//! has passed, or none, is a full bucket. So the TAT is the entry's
//! deadline: the bucket costs no header bits, and goes by itself when it is
//! full, as any expired entry does.
//!
//! Deadlines are whole milliseconds, too coarse for a bucket that refills
//! faster than that. The entry's value is what the deadline was rounded up
//! by, in microseconds. Kept relative to the deadline, it holds across a
//! snapshot, which moves deadlines from one clock to another. It is written
//! as a MessagePack extension of a type of its own, which is what tells a
//! bucket from a value some client stored.
//!
//! The first take of a bucket makes its entry, the next ones change the two
//! numbers where they are, as an increment does a counter's (see
//! [`incr`](super::incr)). A reader without the mutex may so pair one's new
//! value with the other's old one. Only a snapshot looks at both, and a
//! bucket it catches in between is off by less than a millisecond.

use parking_lot::MutexGuard;

use super::incr::Encoded;
use super::{Entry, Guard, MAX_DEADLINE, Queues, Retired, Shard, TooLarge};

/// Most buckets one [`Cache::take_tokens`](crate::Cache::take_tokens) takes from.
pub const MAX_BUCKETS: usize = 16;

/// The longest a bucket may take to fill, some 17 years: half of what a
/// deadline holds, so that none is ever cut short.
pub const MAX_FILL_US: u64 = MAX_DEADLINE.div_ceil(2) * 1000;

/// How a bucket's value starts: MessagePack's `fixext 2` and the extension
/// type (0 is the TypeScript client's `bigint`). Two bytes follow.
const MARK: [u8; 2] = [0xd5, 1];
/// Bytes of a bucket's value.
pub(crate) const VALUE: usize = MARK.len() + 2;

/// A bucket to take a token from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Bucket<'a> {
    pub key: &'a [u8],
    /// The most tokens it holds: how many requests may come at once.
    pub capacity: u32,
    /// Microseconds until it gets one token back.
    pub refill_us: u64,
}

impl Bucket<'_> {
    /// Microseconds an empty bucket takes to fill, if that is a bucket's:
    /// neither none nor beyond [`MAX_FILL_US`].
    pub(crate) fn fill_us(&self) -> Option<u64> {
        self.refill_us
            .checked_mul(u64::from(self.capacity))
            .filter(|us| (1..=MAX_FILL_US).contains(us))
    }
}

/// What a take came to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Tokens {
    /// 0 if a token was taken from every bucket. Otherwise none was, and
    /// this is how many microseconds until each has one.
    pub retry_us: u64,
    /// The bucket that takes longest to have one, if refused.
    pub refused_by: usize,
    remaining: [u32; MAX_BUCKETS],
    len: usize,
}

impl Tokens {
    pub fn allowed(&self) -> bool {
        self.retry_us == 0
    }

    /// The whole tokens each bucket has left, in the order they were given.
    pub fn remaining(&self) -> &[u32] {
        &self.remaining[..self.len]
    }
}

/// Why nothing was looked at or taken. Buckets are named by their place.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum TakeError {
    #[error("{0} buckets: a take is from 1 to {MAX_BUCKETS}")]
    Count(usize),
    #[error("bucket {0}: capacity and refill must be above 0, and it must fill within 17 years")]
    Limit(usize),
    #[error("bucket {0} has the key of an earlier one")]
    Repeated(usize),
    #[error("bucket {0}: its key holds a value that is not a bucket")]
    NotABucket(usize),
    #[error(transparent)]
    TooLarge(#[from] TooLarge),
}

/// A bucket's value: its mark, and how late its deadline is.
pub(super) fn encode(above: u16) -> Encoded {
    let mut bytes = [0; 9];
    bytes[..2].copy_from_slice(&MARK);
    bytes[2..VALUE].copy_from_slice(&above.to_le_bytes());
    let len = VALUE as u8;
    Encoded { bytes, len }
}

/// The TAT of the bucket `e` is, in microseconds; `None` if it is not one.
/// One whose TTL was taken off has none to tell, so it reads as full.
fn tat_of(e: &Entry) -> Option<u64> {
    let above = match e.above() {
        Some(above) => above,
        // From a snapshot, a bucket is an ordinary entry until it is taken
        // from.
        None => match *<&[u8; VALUE]>::try_from(&*e.value()).ok()? {
            [a, b, lo, hi] if [a, b] == MARK => u16::from_le_bytes([lo, hi]),
            _ => return None,
        },
    };
    Some((e.deadline() * 1000).saturating_sub(u64::from(above)))
}

/// What a bucket with this TAT keeps: its deadline, and how many
/// microseconds late that is.
fn split(tat: u64) -> (u64, u16) {
    let deadline = tat.div_ceil(1000).min(MAX_DEADLINE);
    (deadline, (deadline * 1000).saturating_sub(tat) as u16)
}

/// Take a token from every one of `buckets` (each with its shard and hash),
/// or from none if one is empty, at clock reading `now` in microseconds.
/// They are 1 to [`MAX_BUCKETS`], of distinct keys and with a
/// [`fill_us`](Bucket::fill_us).
///
/// The shards' mutexes are all held from the first look to the last write,
/// so of requests racing for a bucket's last token one gets it. They are
/// taken in the shards' order in memory. Nothing else holds two, so no
/// thread ever waits for one while another waits for it.
pub(crate) fn take(
    buckets: &[(&Shard, u64, Bucket<'_>)],
    now: u64,
    guard: &Guard,
) -> Result<(Tokens, Retired), TakeError> {
    let n = buckets.len();
    let mut order: [usize; MAX_BUCKETS] = std::array::from_fn(|i| i);
    order[..n].sort_unstable_by_key(|&i| std::ptr::from_ref(buckets[i].0).addr());
    // A shard's guard is at the first of its buckets in `order`; `at` says
    // where that is, for each of them.
    let mut held: [Option<MutexGuard<'_, Queues>>; MAX_BUCKETS] = [const { None }; MAX_BUCKETS];
    let mut at = [0; MAX_BUCKETS];
    for (k, &i) in order[..n].iter().enumerate() {
        let shard = buckets[i].0;
        at[i] = match k.checked_sub(1).map(|p| order[p]) {
            Some(p) if std::ptr::eq(buckets[p].0, shard) => at[p],
            _ => {
                held[i] = Some(shard.q.lock());
                i
            }
        };
    }

    let ms = now / 1000;
    let mut tats = [now; MAX_BUCKETS];
    let mut tokens = Tokens {
        retry_us: 0,
        refused_by: 0,
        remaining: [0; MAX_BUCKETS],
        len: n,
    };
    // The buckets there are.
    let mut live = [const { None }; MAX_BUCKETS];
    for (i, (shard, hash, b)) in buckets.iter().enumerate() {
        if let Some(e) = shard.index.get(*hash, b.key, guard)
            && !e.expired(ms)
        {
            tats[i] = tat_of(&e).ok_or(TakeError::NotABucket(i))?.max(now);
            live[i] = Some(e);
        }
        let fill = b.fill_us().ok_or(TakeError::Limit(i))?;
        let wait = (tats[i] + b.refill_us).saturating_sub(now + fill);
        if wait > tokens.retry_us {
            tokens.retry_us = wait;
            tokens.refused_by = i;
        }
    }

    let mut retired = Retired::default();
    for (i, (shard, hash, b)) in buckets.iter().enumerate() {
        // Making room for a bucket before this one may have evicted it.
        let e = live[i].take().filter(|e| e.live());
        if tokens.allowed() {
            tats[i] += b.refill_us;
            let q = held[at[i]].as_mut().expect("its shard was locked above");
            let (deadline, above) = split(tats[i]);
            match e {
                // Never to a sooner deadline, so the bounds the purge and
                // the crawler go by hold; one that had none is in none.
                Some(e) if e.deadline() != 0 && e.set_cell(i64::from(above), &encode(above)) => {
                    debug_assert!(deadline >= e.deadline());
                    e.set_deadline(deadline);
                    q.overwritten(*hash, &e);
                }
                _ => {
                    let cx = shard.cx(true, || ms, guard);
                    shard.put::<false>(q, Entry::bucket(b.key, above, *hash, deadline), &cx);
                }
            }
        } else if let Some(e) = e {
            // A bucket that keeps refusing is in use: evicted, it would be
            // full again.
            e.touch();
        }
        let left = (now + b.fill_us().unwrap_or(0)).saturating_sub(tats[i]);
        tokens.remaining[i] = (left / b.refill_us) as u32;
    }
    if tokens.allowed() {
        for (i, q) in held.iter_mut().enumerate() {
            if let Some(q) = q {
                let shard = buckets[i].0;
                q.keep_warm(&shard.index, guard);
                retired += shard.take(q);
            }
        }
    }
    Ok((tokens, retired))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicU32, Ordering::Relaxed};

    use super::*;
    use crate::Cache;

    const S: u64 = 1_000_000;

    fn bucket(key: &[u8], capacity: u32, refill_us: u64) -> Bucket<'_> {
        Bucket {
            key,
            capacity,
            refill_us,
        }
    }

    /// Capacity at once, then one a refill, and the wait to the microsecond.
    #[test]
    fn a_burst_and_then_one_a_refill() {
        let c = Cache::for_tests(1 << 20, 4);
        let t = c.now_us();
        let b = [bucket(b"k", 3, 60 * S)];
        for left in [2, 1, 0] {
            let r = c.take_tokens_at(&b, t).unwrap();
            assert!(r.allowed());
            assert_eq!(r.remaining(), [left]);
        }
        let r = c.take_tokens_at(&b, t).unwrap();
        assert_eq!((r.retry_us, r.refused_by), (60 * S, 0));
        assert_eq!(r.remaining(), [0]);
        // The bucket is full three refills on, which is its TTL: read on the
        // coarse clock, which may be a tick behind.
        let left = c.ttl(b"k").unwrap().unwrap().get();
        assert!((179_000..=180_012).contains(&left), "{left}");
        assert_eq!(c.take_tokens_at(&b, t + 60 * S - 1).unwrap().retry_us, 1);
        assert!(c.take_tokens_at(&b, t + 60 * S).unwrap().allowed());
        assert!(!c.take_tokens_at(&b, t + 60 * S).unwrap().allowed());
    }

    /// Full again, the bucket is an expired entry and nothing else.
    #[test]
    fn a_full_bucket_expires() {
        let c = Cache::for_tests(1 << 20, 1);
        let b = [bucket(b"k", 2, 1_000 * 1_000)];
        assert_eq!(c.take_tokens(&b).unwrap().remaining(), [1]);
        assert!(c.get(b"k").is_some());
        c.advance(1_100);
        assert!(c.get(b"k").is_none());
        assert_eq!(c.take_tokens(&b).unwrap().remaining(), [1]);
        assert_eq!(c.len(), 1);
    }

    /// A take from several buckets, in one shard or in several, leaves all
    /// of them alone when one refuses, and names the one refusing longest.
    #[test]
    fn all_of_them_or_none() {
        for shards in [1, 16] {
            let c = Cache::for_tests(16 << 20, shards);
            let t = c.now_us();
            let (a, b, d) = (
                bucket(b"a", 1, 10 * S),
                bucket(b"b", 5, S),
                bucket(b"d", 1, 30 * S),
            );
            assert_eq!(c.take_tokens_at(&[a, b], t).unwrap().remaining(), [0, 4]);
            let r = c.take_tokens_at(&[b, d, a], t).unwrap();
            assert_eq!((r.retry_us, r.refused_by), (10 * S, 2));
            assert_eq!(r.remaining(), [4, 1, 0]);
            assert!(c.get(b"d").is_none(), "a refused take makes no bucket");
            assert!(c.take_tokens_at(&[d], t).unwrap().allowed());
            let r = c.take_tokens_at(&[a, b, d], t).unwrap();
            assert_eq!((r.retry_us, r.refused_by), (30 * S, 2));
            assert_eq!(c.take_tokens_at(&[b], t).unwrap().remaining(), [3]);
        }
    }

    /// Refills shorter than a millisecond are counted to the microsecond,
    /// though the deadline is not.
    #[test]
    fn refills_shorter_than_a_millisecond() {
        let c = Cache::for_tests(1 << 20, 1);
        let start = c.now_us();
        // 3333 requests a second, asked for every 50 us of one second.
        let b = [bucket(b"k", 1, 300)];
        let allowed = (0..20_000)
            .filter(|i| c.take_tokens_at(&b, start + i * 50).unwrap().allowed())
            .count();
        assert_eq!(allowed, 1_000_000usize.div_ceil(300));
    }

    /// The same answers as the textbook's algorithm over a map, on random
    /// buckets, times and limits that change from call to call.
    #[test]
    fn answers_as_a_model_does() {
        let c = Cache::for_tests(16 << 20, 4);
        let mut model: HashMap<Vec<u8>, u64> = HashMap::new();
        let mut now = c.now_us();
        let mut x = 0x9e37_79b9_u64;
        let mut rand = |n: u64| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x % n
        };
        let (mut allowed, mut refused) = (0, 0);
        for _ in 0..50_000 {
            now += rand(3_000);
            let n = 1 + rand(4) as usize;
            let first = rand(12);
            let keys: Vec<Vec<u8>> = (0..n as u64)
                .map(|i| format!("bucket:{}", (first + i) % 12).into_bytes())
                .collect();
            let buckets: Vec<Bucket> = keys
                .iter()
                .map(|k| bucket(k, 1 + rand(4) as u32, 1 + rand(20_000)))
                .collect();
            let tats: Vec<u64> = keys
                .iter()
                .map(|k| model.get(k).copied().unwrap_or(0).max(now))
                .collect();
            let waits: Vec<u64> = buckets
                .iter()
                .zip(&tats)
                .map(|(b, tat)| {
                    (tat + b.refill_us).saturating_sub(now + b.refill_us * u64::from(b.capacity))
                })
                .collect();
            let wait = *waits.iter().max().unwrap();
            let r = c.take_tokens_at(&buckets, now).unwrap();
            assert_eq!(r.retry_us, wait);
            if wait > 0 {
                refused += 1;
                assert_eq!(Some(r.refused_by), waits.iter().position(|&w| w == wait));
            } else {
                allowed += 1;
                for ((k, tat), b) in keys.iter().zip(&tats).zip(&buckets) {
                    model.insert(k.clone(), tat + b.refill_us);
                }
            }
            for (i, b) in buckets.iter().enumerate() {
                let tat = tats[i] + if wait == 0 { b.refill_us } else { 0 };
                let left = (now + b.refill_us * u64::from(b.capacity)).saturating_sub(tat);
                assert_eq!(u64::from(r.remaining()[i]), left / b.refill_us);
            }
        }
        assert!(allowed > 5_000 && refused > 5_000, "{allowed} {refused}");
    }

    /// Threads taking from overlapping buckets, named in different orders,
    /// neither deadlock nor pass more than a bucket holds.
    #[test]
    fn racing_takes_share_the_tokens() {
        let c = Cache::for_tests(16 << 20, 8);
        let keys: Vec<Vec<u8>> = (0..6).map(|i| vec![b'k', i]).collect();
        let taken: Vec<AtomicU32> = keys.iter().map(|_| AtomicU32::new(0)).collect();
        std::thread::scope(|s| {
            for t in 0..8usize {
                let (c, keys, taken) = (&c, &keys, &taken);
                s.spawn(move || {
                    for i in 0..5_000 {
                        let (a, b) = ((t + i) % 6, (t + i + 1 + i % 5) % 6);
                        let buckets = [a, b].map(|k| bucket(&keys[k], 700, 3_600 * S));
                        if c.take_tokens(&buckets).unwrap().allowed() {
                            taken[a].fetch_add(1, Relaxed);
                            taken[b].fetch_add(1, Relaxed);
                        }
                    }
                });
            }
        });
        let taken: Vec<u32> = taken.iter().map(|t| t.load(Relaxed)).collect();
        for (k, &n) in keys.iter().zip(&taken) {
            let r = c.take_tokens(&[bucket(k, 701, 3_600 * S)]).unwrap();
            assert!(n <= 700, "{taken:?}");
            assert_eq!(r.remaining(), [700 - n], "every token is accounted for");
        }
        assert!(taken.contains(&700), "{taken:?}");
    }

    /// What is not a bucket is refused and left as it was, along with the
    /// buckets named beside it.
    #[test]
    fn other_values_are_not_buckets() {
        let c = Cache::for_tests(1 << 20, 4);
        let (a, v) = (bucket(b"a", 2, S), bucket(b"v", 2, S));
        for value in [&b"value"[..], b"four", b""] {
            c.set(b"v", value).unwrap();
            assert_eq!(c.take_tokens(&[a, v]), Err(TakeError::NotABucket(1)));
            assert_eq!(c.get(b"v").unwrap().value(), value);
            assert!(c.get(b"a").is_none());
        }
        // One that expired is not there.
        c.set_ex(b"v", b"value", 1_000u64).unwrap();
        c.advance(2_000);
        assert!(c.take_tokens(&[a, v]).unwrap().allowed());
        // Deleted, a bucket is full; as it is with its TTL taken off.
        assert_eq!(c.take_tokens(&[v]).unwrap().remaining(), [0]);
        assert!(c.del(b"v"));
        assert_eq!(c.take_tokens(&[v]).unwrap().remaining(), [1]);
        assert!(c.persist(b"v"));
        assert_eq!(c.take_tokens(&[v]).unwrap().remaining(), [1]);
    }

    #[test]
    fn what_cannot_be_a_take_is_refused() {
        let c = Cache::for_tests(1 << 20, 4);
        assert_eq!(c.take_tokens(&[]), Err(TakeError::Count(0)));
        let keys: Vec<[u8; 1]> = (0..17).map(|i| [i]).collect();
        let many: Vec<Bucket> = keys.iter().map(|k| bucket(k, 1, S)).collect();
        assert_eq!(c.take_tokens(&many), Err(TakeError::Count(17)));
        assert!(c.take_tokens(&many[..16]).unwrap().allowed());
        let good = bucket(b"k", 1, S);
        for (capacity, refill) in [(0, S), (1, 0), (1, MAX_FILL_US + 1), (u32::MAX, u64::MAX)] {
            let bad = bucket(b"bad", capacity, refill);
            assert_eq!(c.take_tokens(&[good, bad]), Err(TakeError::Limit(1)));
        }
        assert_eq!(c.take_tokens(&[good, good]), Err(TakeError::Repeated(1)));
        let long = vec![0; 2 << 20];
        assert!(matches!(
            c.take_tokens(&[good, bucket(&long, 1, S)]),
            Err(TakeError::TooLarge(_))
        ));
        assert!(c.get(b"k").is_none(), "nothing was taken");
        let longest = [bucket(b"k", 1, MAX_FILL_US)];
        let now = c.now_us();
        assert!(c.take_tokens_at(&longest, now).unwrap().allowed());
        assert_eq!(
            c.take_tokens_at(&longest, now).unwrap().retry_us,
            MAX_FILL_US
        );
    }

    /// Buckets are charged as the entries they are: many of them stay in
    /// the budget, and one in use outlives those that are not.
    #[test]
    fn a_bucket_in_use_is_not_evicted() {
        let c = Cache::for_tests(256 << 10, 1);
        let hot = [bucket(b"hot", 2, 3_600 * S)];
        assert!(c.take_tokens(&hot).unwrap().allowed());
        assert!(c.take_tokens(&hot).unwrap().allowed());
        for i in 0..50_000u32 {
            let key = i.to_le_bytes();
            assert!(
                c.take_tokens(&[bucket(&key, 2, 3_600 * S)])
                    .unwrap()
                    .allowed()
            );
            // Every one of these is refused, so none is a write.
            if i % 50 == 0 {
                assert!(!c.take_tokens(&hot).unwrap().allowed(), "lost at {i}");
            }
        }
        assert!(c.used_bytes() <= 256 << 10);
        assert!(c.stats().evictions > 0);
    }

    /// From the second take on a bucket's entry stays where it is, and is
    /// read as the value a new one would have.
    #[test]
    fn a_bucket_is_changed_in_place() {
        let c = Cache::for_tests(1 << 20, 1);
        let t = c.now_us();
        let b = [bucket(b"k", 100, 1_234_567)];
        c.take_tokens_at(&b, t).unwrap();
        let first = c.get(b"k").unwrap();
        for n in 2..=100 {
            assert_eq!(c.take_tokens_at(&b, t).unwrap().remaining(), [100 - n]);
            let e = c.get(b"k").unwrap();
            assert!(Entry::ptr_eq(&first, &e));
            let (deadline, above) = split(t + u64::from(n) * 1_234_567);
            assert_eq!(e.deadline(), deadline);
            assert_eq!(e.value(), *encode(above));
        }
        assert_eq!(c.incr(b"k", 1, 0), Err(crate::IncrError::NotAnInteger));
        // Without a TTL it is full, and the next take gives it one that ends.
        assert!(c.persist(b"k"));
        assert_eq!(c.take_tokens_at(&b, t).unwrap().remaining(), [99]);
        c.advance(1_300);
        c.set_ex(b"other", b"v", 60_000).unwrap();
        assert!(c.get(b"k").is_none());
    }

    /// Buckets of one take that evict each other: every take counts.
    #[test]
    fn a_take_that_evicts_its_own_buckets() {
        let key = |i: u8| [i; 100];
        // Room for about 12 of them.
        let c = Cache::for_tests(12 * 176, 1);
        let t = c.now_us();
        for round in 0..200u8 {
            let keys: [_; 16] =
                std::array::from_fn(|i| key(round.wrapping_mul(7).wrapping_sub(i as u8)));
            let take = keys.each_ref().map(|k| bucket(k, 1_000, S));
            let r = c.take_tokens_at(&take, t).unwrap();
            // New ones first, whose room was made of the old ones after them.
            // The last is there, with what the take said it has.
            let left = c.take_tokens_at(&take[15..], t).unwrap().remaining()[0];
            assert_eq!(left, r.remaining()[15] - 1);
            assert!(c.used_bytes() <= 12 * 176);
        }
    }

    /// A take is a write: the lease on its key goes, and an expired reading
    /// of what was there with it.
    #[test]
    fn a_take_cancels_a_lease() {
        let c = Cache::for_tests(1 << 20, 1);
        let guard = crate::epoch::pin();
        let crate::Leased::Won(token) = c.lease_get_in(b"k", 10_000, &guard) else {
            panic!("a miss wins the lease");
        };
        assert!(c.take_tokens(&[bucket(b"k", 1, S)]).unwrap().allowed());
        assert!(!c.lease_set(token, b"k", b"v", 0).unwrap());
    }
}
