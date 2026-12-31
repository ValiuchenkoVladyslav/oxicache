//! The requests [`Cluster::get`], [`Cluster::set`], [`Cluster::incr`],
//! [`Cluster::decr`] and
//! [`Cluster::take_tokens`] hand back: builders
//! that send nothing until awaited, each option a method that may be
//! chained or left out.
//!
//! ```ignore
//! c.set("k", &v).await?;                                   // no expiry
//! c.set("k", &v).ex(ttl).await?;                           // for `ttl`
//! c.set("k", &v).ex(ttl).early(window).await?;             // and refreshed early
//! let stored: bool = c.set("k", &v).ex(ttl).lease(token).await?;
//! let locked: bool = c.set("lock", &me).ex(ttl).if_absent().await?;
//! let user = c.get::<User>("k").await?;                    // Option<User>
//! let lease = c.get::<User>("k").lease(hold).await?;       // Lease<User>
//! let n: i64 = c.incr("hits", 1).ex(ttl).await?;           // `ttl` if it is new
//! let r = c.take_tokens(&buckets).route("signup").await?;  // Tokens
//! ```
//!
//! What may follow what is checked when it compiles: the state an option
//! leaves the builder in is part of its type, so `.early` exists only
//! after `.ex` (a window needs a TTL to end), each option can be given at
//! most once, and a [`Get`] has no `.ex` or `.early` at all.
//!
//! ```no_run
//! # use std::time::Duration;
//! # async fn f(c: oxicache_client::Cluster, token: oxicache_client::LeaseToken) -> oxicache_client::Result<()> {
//! let s = Duration::from_secs(1);
//! c.set("k", 1).await?;
//! c.set("k", 1).ex(s).await?;
//! c.set("k", 1).ex(s).early(s).await?;
//! let _: bool = c.set("k", 1).lease(token).ex(s).early(s).await?;
//! let _: bool = c.set("k", 1).if_absent().await?;
//! let _: bool = c.set("k", 1).if_absent().ex(s).early(s).await?;
//! let _: Option<u8> = c.get("k").await?;
//! let _ = c.get::<u8>("k").lease(s).await?;
//! # Ok(()) }
//! ```
//!
//! ```compile_fail
//! # async fn f(c: oxicache_client::Cluster) {
//! c.get::<u8>("k").early(std::time::Duration::ZERO).await; // a get has no early refresh
//! # }
//! ```
//!
//! ```compile_fail
//! # async fn f(c: oxicache_client::Cluster) {
//! c.set("k", 1).early(std::time::Duration::ZERO).await; // no window without a TTL
//! # }
//! ```
//!
//! ```compile_fail
//! # async fn f(c: oxicache_client::Cluster) {
//! let s = std::time::Duration::ZERO;
//! c.set("k", 1).ex(s).ex(s).await; // one TTL
//! # }
//! ```
//!
//! ```compile_fail
//! # async fn f(c: oxicache_client::Cluster, token: oxicache_client::LeaseToken) {
//! c.set("k", 1).lease(token).if_absent().await; // a lease set or an add, not both
//! # }
//! ```
//!
//! Awaiting a builder boxes its future once: naming the future of an
//! `async fn` in an [`IntoFuture`] impl needs `impl Trait` in associated
//! types, which stable Rust does not have yet. That box costs about 5 %
//! of single-key throughput with many requests in flight (see round 48 in
//! `docs/performance.md`).
//!
//! TODO: once `impl_trait_in_assoc_type` is stable, make [`Pending`]
//! `impl Future<Output = Result<T>> + Send + 'a` and drop the `Box::pin`s
//! in `Cluster::send`.

use std::future::{Future, IntoFuture};
use std::marker::PhantomData;
use std::pin::Pin;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use oxicache_wire::{self as wire, Op, Status};
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::route::Via;
use crate::{
    Body, Cluster, Lease, LeaseToken, Reply, Result, encode_value, millis_u32, refused, ttl_ms,
};

/// The future an awaited request runs.
pub type Pending<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

/// How an answer's status and body turn into what the request answers.
pub(crate) type Decode<T> = fn(Status, Bytes) -> Result<T>;

/// A future that has already failed: a request refused before sending.
fn failed<'a, T: 'a>(e: crate::Error) -> Pending<'a, T> {
    Box::pin(async move { Err(e) })
}

/// A [`Get`] that answers the value, if there is one.
#[derive(Debug, Clone, Copy, Default)]
pub struct Plain;

/// A [`Get`] that asks for a lease on a miss, for this many milliseconds.
#[derive(Debug, Clone, Copy)]
pub struct Leased(u32);

/// A [`Set`] with no expiry.
#[derive(Debug, Clone, Copy, Default)]
pub struct Forever;

/// A [`Set`] that expires, given by [`Set::ex`].
#[derive(Debug, Clone, Copy)]
pub struct Expires;

/// A [`Set`] that expires and is refreshed early, given by [`Set::early`].
#[derive(Debug, Clone, Copy)]
pub struct Early;

/// A [`Set`] that stores whatever the key held: it answers `()`.
#[derive(Debug, Clone, Copy, Default)]
pub struct Unleased;

/// A [`Set`] that stores only if the key is not cached (ADD), given by
/// [`Set::if_absent`]: it answers whether it stored.
#[derive(Debug, Clone, Copy, Default)]
pub struct IfAbsent;

/// A GET of `key`, decoded as `V`. Await it for `Option<V>`, or first ask
/// for a [`lease`](Self::lease) on a miss.
#[must_use = "a get sends nothing until it is awaited"]
pub struct Get<'a, V, L = Plain> {
    cluster: &'a Cluster,
    key: Body,
    lease: L,
    _value: PhantomData<fn() -> V>,
}

impl<'a, V> Get<'a, V> {
    pub(crate) fn new(cluster: &'a Cluster, key: &[u8]) -> Self {
        Self {
            cluster,
            key: Body::copy(key),
            lease: Plain,
            _value: PhantomData,
        }
    }

    /// GET with a lease on a miss (memcache leases): of the callers that
    /// miss the key, the first is handed [`Lease::Won`] and a token, and is
    /// expected to recompute the value and store it with
    /// [`Set::lease`]; the others are told to [`Lease::Wait`] while it
    /// does, instead of all recomputing. A write or delete of the key in
    /// the meantime cancels the lease, and the refill with it, so a value
    /// read before an invalidation cannot land after it. The lease lasts
    /// `lease` (rounded up to whole milliseconds, at most an hour): a
    /// holder that never stores frees the key for the next reader then.
    ///
    /// With several zones this is how to fill the cache: what is stored with a
    /// lease was only read, so it leaves the copies of the other zones alone,
    /// where a plain set removes them.
    ///
    /// Not re-issued if the connection is lost after it was sent: a second
    /// copy would find the first one's lease and wait it out.
    pub fn lease(self, lease: Duration) -> Get<'a, V, Leased> {
        Get {
            cluster: self.cluster,
            key: self.key,
            lease: Leased(millis_u32(lease)),
            _value: PhantomData,
        }
    }
}

impl<'a, V: DeserializeOwned + 'a> IntoFuture for Get<'a, V> {
    type Output = Result<Option<V>>;
    type IntoFuture = Pending<'a, Option<V>>;

    fn into_future(self) -> Self::IntoFuture {
        let key = self.key.clone();
        self.cluster
            .send(&key, Op::Get, self.key, Via::Key, Option::<V>::reply)
    }
}

impl<'a, V: DeserializeOwned + 'a> IntoFuture for Get<'a, V, Leased> {
    type Output = Result<Lease<V>>;
    type IntoFuture = Pending<'a, Lease<V>>;

    fn into_future(self) -> Self::IntoFuture {
        let body = wire::encode_lease_get(&self.key, self.lease.0);
        self.cluster.send(
            &self.key,
            Op::LeaseGet,
            body.into(),
            Via::Key,
            Lease::<V>::reply,
        )
    }
}

/// A SET of `value` under `key`, replacing what was there. Await it as it
/// is to store the value with no expiry, or first give it a TTL with
/// [`ex`](Self::ex), then an early refresh window with
/// [`early`](Self::early), and a lease's token with [`lease`](Self::lease)
/// or [`if_absent`](Self::if_absent) to store only into a missing key (in
/// any order, each at most once).
#[must_use = "a set sends nothing until it is awaited"]
pub struct Set<'a, K, V, E = Forever, L = Unleased> {
    cluster: &'a Cluster,
    key: K,
    value: V,
    /// Milliseconds, zero for no expiry.
    ttl: u64,
    /// Milliseconds, zero for none.
    early: u32,
    lease: L,
    _expiry: PhantomData<E>,
}

impl<'a, K, V> Set<'a, K, V> {
    pub(crate) fn new(cluster: &'a Cluster, key: K, value: V) -> Self {
        Self {
            cluster,
            key,
            value,
            ttl: 0,
            early: 0,
            lease: Unleased,
            _expiry: PhantomData,
        }
    }
}

impl<'a, K, V, E, L> Set<'a, K, V, E, L> {
    /// The same set in another state.
    fn to<E2, L2>(self, lease: impl FnOnce(L) -> L2) -> Set<'a, K, V, E2, L2> {
        Set {
            cluster: self.cluster,
            key: self.key,
            value: self.value,
            ttl: self.ttl,
            early: self.early,
            lease: lease(self.lease),
            _expiry: PhantomData,
        }
    }
}

impl<'a, K, V, L> Set<'a, K, V, Forever, L> {
    /// Store the value for `ttl`: after that the key reads as missing. The
    /// server keeps time to the millisecond; a `ttl` is rounded up to whole
    /// milliseconds, and at least one.
    pub fn ex(mut self, ttl: Duration) -> Set<'a, K, V, Expires, L> {
        self.ttl = ttl_ms(ttl);
        self.to(|l| l)
    }
}

impl<'a, K, V, L> Set<'a, K, V, Expires, L> {
    /// Refresh the value early (XFetch): a GET `r` before the TTL runs out
    /// finds the key missing with probability `exp(-r / early)`, each GET
    /// drawing for itself, so one reader refreshes it a little before it
    /// expires, at a random time, while the others still read it. `early`
    /// is about how long the value takes to recompute; the server keeps it
    /// to the millisecond (rounded up) within an eighth below, and at most
    /// about 46 days. A zero `early` is none.
    ///
    /// With a [`lease`](Self::lease), the reader whose GET draws the
    /// refresh through [`Get::lease`] wins the lease, and the others keep
    /// reading the value meanwhile.
    pub fn early(mut self, early: Duration) -> Set<'a, K, V, Early, L> {
        self.early = millis_u32(early);
        self.to(|l| l)
    }
}

impl<'a, K, V, E> Set<'a, K, V, E, Unleased> {
    /// Store the value only if `token` is still the lease out on the key
    /// (see [`Get::lease`]); the set then answers whether it was, and so
    /// whether the value was stored. A write or delete of the key since
    /// the lease was granted, or its running out, means it is not; the
    /// value is then stale, or someone else's turn, and nothing is stored.
    pub fn lease(self, token: LeaseToken) -> Set<'a, K, V, E, LeaseToken> {
        self.to(|_| token)
    }

    /// Store the value only if the key is not cached (ADD, or SET NX); the
    /// set then answers whether it stored. The look and the store are one
    /// step on the server, so of several callers racing to set a missing
    /// key exactly one gets `true`: the primitive for a lock or for
    /// deduplication, among the clients of one zone. Give a lock a TTL with [`ex`](Self::ex), so that a
    /// holder that dies does not hold it for good.
    ///
    /// An entry whose TTL has run out is missing; one inside its early
    /// refresh window is not. Storing cancels a lease out on the key, as
    /// any write does. Not re-issued if the connection is lost after it
    /// was sent: a second copy would find the first one's value and answer
    /// `false`.
    ///
    /// ```ignore
    /// if c.set("lock:job:7", &me).ex(Duration::from_secs(30)).if_absent().await? {
    ///     // ours until we delete it, or for 30 s
    /// }
    /// ```
    pub fn if_absent(self) -> Set<'a, K, V, E, IfAbsent> {
        self.to(|_| IfAbsent)
    }
}

impl<'a, K: AsRef<[u8]>, V: Serialize, E, L> Set<'a, K, V, E, L> {
    /// Send the body `prefix` starts and the value ends. The value is
    /// serialised into a buffer the thread reuses, then the body is one copy
    /// of exactly its size.
    fn send<T: 'a>(
        self,
        decode: Decode<T>,
        prefix: impl FnOnce(&mut BytesMut, &[u8], u64, u32) -> Op,
    ) -> Pending<'a, T> {
        let key = self.key.as_ref();
        let encoded = encode_value(self.value, self.cluster.inner.compress_above, |buf| {
            prefix(buf, key, self.ttl, self.early)
        });
        match encoded {
            Ok((op, body)) => self.cluster.send(key, op, body.into(), Via::Key, decode),
            Err(e) => failed(e),
        }
    }
}

impl<'a, K: AsRef<[u8]>, V: Serialize, E> IntoFuture for Set<'a, K, V, E, IfAbsent> {
    type Output = Result<bool>;
    type IntoFuture = Pending<'a, bool>;

    fn into_future(self) -> Self::IntoFuture {
        self.send(bool::reply, |buf, key, ttl, early| {
            wire::put_set_xf_key(buf, key, ttl, early);
            Op::Add
        })
    }
}

impl<'a, K: AsRef<[u8]>, V: Serialize, E> IntoFuture for Set<'a, K, V, E, Unleased> {
    type Output = Result<()>;
    type IntoFuture = Pending<'a, ()>;

    /// A SET, or with a TTL a SETEX, or a SETXF if it has a window.
    fn into_future(self) -> Self::IntoFuture {
        // A set's answer is that it was written, whatever its status.
        self.send(
            |_, _| Ok(()),
            |buf, key, ttl, early| match (ttl, early) {
                (0, _) => {
                    wire::put_set_key(buf, key);
                    Op::Set
                }
                (ttl, 0) => {
                    wire::put_set_ex_key(buf, key, ttl);
                    Op::SetEx
                }
                (ttl, early) => {
                    wire::put_set_xf_key(buf, key, ttl, early);
                    Op::SetXf
                }
            },
        )
    }
}

impl<'a, K: AsRef<[u8]>, V: Serialize, E> IntoFuture for Set<'a, K, V, E, LeaseToken> {
    type Output = Result<bool>;
    type IntoFuture = Pending<'a, bool>;

    fn into_future(self) -> Self::IntoFuture {
        let LeaseToken(token) = self.lease;
        self.send(bool::reply, |buf, key, ttl, early| {
            wire::put_lease_set_key(buf, key, token, ttl, early);
            Op::LeaseSet
        })
    }
}

/// An INCR or DECR of a key, given by [`Cluster::incr`] and
/// [`Cluster::decr`]. Await it for what the counter now is, or first give a counter it makes a TTL with [`ex`](Self::ex).
#[must_use = "an incr or decr sends nothing until it is awaited"]
pub struct Incr<'a, E = Forever> {
    cluster: &'a Cluster,
    op: Op,
    key: Body,
    delta: i64,
    /// Milliseconds, zero for no expiry.
    ttl: u64,
    _expiry: PhantomData<E>,
}

impl<'a> Incr<'a> {
    pub(crate) fn new(cluster: &'a Cluster, op: Op, key: &[u8], delta: i64) -> Self {
        Self {
            cluster,
            op,
            key: Body::copy(key),
            delta,
            ttl: 0,
            _expiry: PhantomData,
        }
    }

    /// If the key is missing, have the counter made for it expire after
    /// `ttl` (rounded up to whole milliseconds, and at least one). A counter
    /// that is there keeps the TTL it has, or its lack of one, so one counts
    /// for `ttl` from its first increment and then starts over.
    pub fn ex(self, ttl: Duration) -> Incr<'a, Expires> {
        Incr {
            cluster: self.cluster,
            op: self.op,
            key: self.key,
            delta: self.delta,
            ttl: ttl_ms(ttl),
            _expiry: PhantomData,
        }
    }
}

impl<'a, E> IntoFuture for Incr<'a, E> {
    type Output = Result<i64>;
    type IntoFuture = Pending<'a, i64>;

    fn into_future(self) -> Self::IntoFuture {
        let body = wire::encode_incr(&self.key, self.delta, self.ttl);
        self.cluster
            .send(&self.key, self.op, body.into(), Via::Key, i64::reply)
    }
}

/// A rate limit bucket, as [`Cluster::take_tokens`] takes from it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Bucket<'a> {
    key: &'a [u8],
    capacity: u32,
    refill_every: Duration,
}

impl<'a> Bucket<'a> {
    /// The bucket under `key`: it holds `capacity` tokens, so that many
    /// requests may come at once, and gets one back every `refill_every`
    /// (rounded up to whole microseconds). The server refuses a zero of
    /// either, and a bucket that takes over 17 years to fill.
    pub fn new<K: AsRef<[u8]> + ?Sized>(key: &'a K, capacity: u32, refill_every: Duration) -> Self {
        Self {
            key: key.as_ref(),
            capacity,
            refill_every,
        }
    }
}

/// What [`Cluster::take_tokens`] answers. `remaining` is the whole tokens
/// each bucket has left, in the order they were given.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Tokens {
    /// A token was taken from every bucket: go on.
    Taken { remaining: Vec<u32> },
    /// A bucket was empty, and nothing was taken from any.
    Refused {
        /// How long until every bucket has a token, if no one else takes it.
        retry_after: Duration,
        /// The place in the buckets given of the one that takes longest.
        refused_by: usize,
        remaining: Vec<u32>,
    },
}

impl Tokens {
    /// Whether the tokens were taken.
    pub fn allowed(&self) -> bool {
        matches!(self, Self::Taken { .. })
    }

    /// The whole tokens each bucket has left.
    pub fn remaining(&self) -> &[u32] {
        let (Self::Taken { remaining } | Self::Refused { remaining, .. }) = self;
        remaining
    }

    fn reply(status: Status, body: Bytes) -> Result<Self> {
        if status != Status::Ok {
            return Err(refused(status, body));
        }
        let n = body.len().saturating_sub(wire::take_reply_size(0)) / size_of::<u32>();
        let r = wire::take_reply(&body, n)?;
        Ok(match r.retry_us {
            0 => Self::Taken {
                remaining: r.remaining,
            },
            us => Self::Refused {
                retry_after: Duration::from_micros(us),
                refused_by: r.refused_by as usize,
                remaining: r.remaining,
            },
        })
    }
}

/// A take from some buckets, given by [`Cluster::take_tokens`]. Await it
/// for [`Tokens`].
#[must_use = "a take sends nothing until it is awaited"]
pub struct TakeTokens<'a> {
    cluster: &'a Cluster,
    buckets: &'a [Bucket<'a>],
    route: Option<&'a [u8]>,
}

impl<'a> TakeTokens<'a> {
    pub(crate) fn new(cluster: &'a Cluster, buckets: &'a [Bucket<'a>]) -> Self {
        Self {
            cluster,
            buckets,
            route: None,
        }
    }

    /// Send the take to the server that owns `route`, rather than the one
    /// that owns the bucket's key. Several buckets have to be on one server
    /// to be taken from in one step, so a zone of several servers needs
    /// this for more than one. The limit's name does: every call that names
    /// a bucket must give the same route, or finds another one, full.
    ///
    /// Calls by key ([`Cluster::del`] to fill a bucket up again, say) ask
    /// the key's own server, so they do not find a routed bucket.
    pub fn route<R: AsRef<[u8]> + ?Sized>(mut self, route: &'a R) -> Self {
        self.route = Some(route.as_ref());
        self
    }
}

impl<'a> IntoFuture for TakeTokens<'a> {
    type Output = Result<Tokens>;
    type IntoFuture = Pending<'a, Tokens>;

    fn into_future(self) -> Self::IntoFuture {
        let n = self.buckets.len();
        if let Some(why) = refusal(self.buckets) {
            return failed(crate::Error::Buckets(why));
        }
        // By how many servers a zone has, not by where the keys fall: that
        // would refuse some users' calls and not others'.
        if self.route.is_none() && n > 1 && self.cluster.most_servers() > 1 {
            return failed(crate::Error::NoRoute(n));
        }
        let body = wire::encode_take(self.buckets.iter().map(|b| wire::Bucket {
            key: b.key,
            capacity: b.capacity,
            refill_us: u64::try_from(b.refill_every.as_nanos().div_ceil(1000)).unwrap_or(u64::MAX),
        }));
        let key = self.route.unwrap_or(self.buckets[0].key);
        let via = Via::Route(Body::copy(key));
        let answer = self
            .cluster
            .send(key, Op::Take, body.into(), via, Tokens::reply);
        Box::pin(async move {
            let tokens = answer.await?;
            match tokens.remaining().len() {
                got if got == n => Ok(tokens),
                got => Err(crate::Error::Count { expected: n, got }),
            }
        })
    }
}

/// Why the server would refuse to take from `buckets`.
fn refusal(buckets: &[Bucket<'_>]) -> Option<&'static str> {
    match buckets {
        [] => Some("no bucket"),
        [_, ..] if buckets.len() > wire::MAX_BUCKETS => Some("more than 16 buckets"),
        _ if buckets.iter().any(|b| b.capacity == 0) => Some("a bucket with no capacity"),
        _ if buckets.iter().any(|b| b.refill_every.is_zero()) => {
            Some("a bucket that refills in no time")
        }
        _ => None,
    }
}
