//! The requests [`Client::get`](crate::Client::get) and
//! [`Client::set`](crate::Client::set) (and their [`Cluster`] twins) hand
//! back: builders that send nothing until awaited, each option a method
//! that may be chained or left out.
//!
//! ```ignore
//! c.set("k", &v).await?;                                   // no expiry
//! c.set("k", &v).ex(ttl).await?;                           // for `ttl`
//! c.set("k", &v).ex(ttl).early(window).await?;             // and refreshed early
//! let stored: bool = c.set("k", &v).ex(ttl).lease(token).await?;
//! let locked: bool = c.set("lock", &me).ex(ttl).if_absent().await?;
//! let user = c.get::<User>("k").await?;                    // Option<User>
//! let lease = c.get::<User>("k").lease(hold).await?;       // Lease<User>
//! ```
//!
//! [`Batch::set`] hands back the same [`Set`], which [`push`](Set::push)
//! puts in the batch where awaiting would send it:
//!
//! ```ignore
//! b.set("k", &v).ex(ttl).early(window).push()?;            // Slot<()>
//! let locked = b.set("lock", &me).ex(ttl).if_absent().push()?; // Slot<bool>
//! ```
//!
//! What may follow what is checked when it compiles: the state an option
//! leaves the builder in is part of its type, so `.early` exists only
//! after `.ex` (a window needs a TTL to end), each option can be given at
//! most once, and a [`Get`] has no `.ex` or `.early` at all.
//!
//! ```no_run
//! # use std::time::Duration;
//! # async fn f(c: oxicache_client::Client, token: oxicache_client::LeaseToken) -> oxicache_client::Result<()> {
//! let s = Duration::from_secs(1);
//! c.set("k", 1).await?;
//! c.set("k", 1).ex(s).await?;
//! c.set("k", 1).ex(s).early(s).await?;
//! let _: bool = c.set("k", 1).lease(token).ex(s).early(s).await?;
//! let _: bool = c.set("k", 1).if_absent().await?;
//! let _: bool = c.set("k", 1).if_absent().ex(s).early(s).await?;
//! let _: Option<u8> = c.get("k").await?;
//! let _ = c.get::<u8>("k").lease(s).await?;
//!
//! let mut b = oxicache_client::Batch::new();
//! let _: oxicache_client::Slot<()> = b.set("k", 1).push()?;
//! let _: oxicache_client::Slot<()> = b.set("k", 1).ex(s).early(s).push()?;
//! let _: oxicache_client::Slot<bool> = b.set("k", 1).if_absent().ex(s).early(s).push()?;
//! # Ok(()) }
//! ```
//!
//! ```compile_fail
//! # async fn f(c: oxicache_client::Client) {
//! c.get::<u8>("k").early(std::time::Duration::ZERO).await; // a get has no early refresh
//! # }
//! ```
//!
//! ```compile_fail
//! # async fn f(c: oxicache_client::Client) {
//! c.set("k", 1).early(std::time::Duration::ZERO).await; // no window without a TTL
//! # }
//! ```
//!
//! ```compile_fail
//! # async fn f(c: oxicache_client::Client) {
//! let s = std::time::Duration::ZERO;
//! c.set("k", 1).ex(s).ex(s).await; // one TTL
//! # }
//! ```
//!
//! ```compile_fail
//! # async fn f(c: oxicache_client::Client, token: oxicache_client::LeaseToken) {
//! c.set("k", 1).lease(token).if_absent().await; // a lease set or an add, not both
//! # }
//! ```
//!
//! ```compile_fail
//! # fn f(mut b: oxicache_client::Batch, token: oxicache_client::LeaseToken) {
//! b.set("k", 1).lease(token).push(); // a batch has no lease sets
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
//! here and in `Cluster::send`; the boxes around `recover` in
//! `Client::call` stay, since they keep the hot path's future small.

use std::future::{Future, IntoFuture};
use std::marker::PhantomData;
use std::pin::Pin;
use std::time::Duration;

use bytes::{BufMut, Bytes};
use oxicache_wire::{self as wire, Op, Status};
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::{
    Batch, Body, Client, Cluster, Lease, LeaseToken, Reply, Result, Slot, early_ms, encode_value,
    lease_ms, ttl_ms,
};

/// The future an awaited request runs.
pub type Pending<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

/// How an answer's status and body turn into what the request answers.
pub(crate) type Decode<T> = fn(Status, Bytes) -> Result<T>;

/// Where an awaited request goes: one server, or the one of a cluster that
/// owns its key.
#[derive(Clone, Copy)]
pub enum Via<'a> {
    Client(&'a Client),
    Cluster(&'a Cluster),
}

impl<'a> Via<'a> {
    /// Send one request; `key` picks the server in a cluster.
    fn send<T: 'a>(self, key: &[u8], op: Op, body: Body, decode: Decode<T>) -> Pending<'a, T> {
        match self {
            Self::Client(c) => Box::pin(async move {
                let (status, body) = c.call(op, body).await?;
                decode(status, body)
            }),
            Self::Cluster(c) => c.send(key, op, body, decode),
        }
    }
}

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
    via: Via<'a>,
    key: Body,
    lease: L,
    _value: PhantomData<fn() -> V>,
}

impl<'a, V> Get<'a, V> {
    pub(crate) fn new(via: Via<'a>, key: &[u8]) -> Self {
        Self {
            via,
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
    /// Not re-issued if the connection is lost after it was sent: a second
    /// copy would find the first one's lease and wait it out.
    pub fn lease(self, lease: Duration) -> Get<'a, V, Leased> {
        Get {
            via: self.via,
            key: self.key,
            lease: Leased(lease_ms(lease)),
            _value: PhantomData,
        }
    }
}

impl<'a, V: DeserializeOwned + 'a> IntoFuture for Get<'a, V> {
    type Output = Result<Option<V>>;
    type IntoFuture = Pending<'a, Option<V>>;

    fn into_future(self) -> Self::IntoFuture {
        let key = self.key.clone();
        self.via.send(&key, Op::Get, self.key, Option::<V>::reply)
    }
}

impl<'a, V: DeserializeOwned + 'a> IntoFuture for Get<'a, V, Leased> {
    type Output = Result<Lease<V>>;
    type IntoFuture = Pending<'a, Lease<V>>;

    fn into_future(self) -> Self::IntoFuture {
        let body = wire::encode_lease_get(&self.key, self.lease.0);
        self.via
            .send(&self.key, Op::LeaseGet, body.into(), Lease::<V>::reply)
    }
}

/// A SET of `value` under `key`, replacing what was there. Await it as it
/// is to store the value with no expiry, or first give it a TTL with
/// [`ex`](Self::ex), then an early refresh window with
/// [`early`](Self::early), and a lease's token with [`lease`](Self::lease)
/// or [`if_absent`](Self::if_absent) to store only into a missing key (in
/// any order, each at most once).
///
/// One from [`Batch::set`] (`W` is the batch) takes the same options but a
/// lease's token, and is [`push`](Self::push)ed instead of awaited.
#[must_use = "a set does nothing until it is awaited, or pushed if it is a batch's"]
pub struct Set<'a, K, V, E = Forever, L = Unleased, W = Via<'a>> {
    via: W,
    key: K,
    value: V,
    /// Milliseconds, zero for no expiry.
    ttl: u64,
    /// Milliseconds, zero for none.
    early: u32,
    lease: L,
    _state: PhantomData<(&'a (), E)>,
}

impl<'a, K, V, W> Set<'a, K, V, Forever, Unleased, W> {
    pub(crate) fn new(via: W, key: K, value: V) -> Self {
        Self {
            via,
            key,
            value,
            ttl: 0,
            early: 0,
            lease: Unleased,
            _state: PhantomData,
        }
    }
}

impl<'a, K, V, E, L, W> Set<'a, K, V, E, L, W> {
    /// The same set in another state.
    fn to<E2, L2>(self, lease: impl FnOnce(L) -> L2) -> Set<'a, K, V, E2, L2, W> {
        Set {
            via: self.via,
            key: self.key,
            value: self.value,
            ttl: self.ttl,
            early: self.early,
            lease: lease(self.lease),
            _state: PhantomData,
        }
    }
}

impl<'a, K, V, L, W> Set<'a, K, V, Forever, L, W> {
    /// Store the value for `ttl`: after that the key reads as missing. The
    /// server keeps time to the millisecond; a `ttl` is rounded up to whole
    /// milliseconds, and at least one.
    pub fn ex(mut self, ttl: Duration) -> Set<'a, K, V, Expires, L, W> {
        self.ttl = ttl_ms(ttl);
        self.to(|l| l)
    }
}

impl<'a, K, V, L, W> Set<'a, K, V, Expires, L, W> {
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
    pub fn early(mut self, early: Duration) -> Set<'a, K, V, Early, L, W> {
        self.early = early_ms(early);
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
}

impl<'a, K, V, E, W> Set<'a, K, V, E, Unleased, W> {
    /// Store the value only if the key is not cached (ADD, or SET NX); the
    /// set then answers whether it stored. The look and the store are one
    /// step on the server, so of several callers racing to set a missing
    /// key exactly one gets `true`: the primitive for a lock or for
    /// deduplication. Give a lock a TTL with [`ex`](Self::ex), so that a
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
    pub fn if_absent(self) -> Set<'a, K, V, E, IfAbsent, W> {
        self.to(|_| IfAbsent)
    }
}

impl<'a, K: AsRef<[u8]>, V: Serialize, E> Set<'a, K, V, E, Unleased, &'a mut Batch> {
    /// Put the set in its batch. The value is encoded now, straight into
    /// the batch's buffer, so one that cannot be serialised is refused here
    /// rather than at send time, and leaves the batch as it was.
    pub fn push(self) -> Result<Slot<()>> {
        let ttl = (self.ttl != 0).then_some((self.ttl, self.early));
        self.via.enc.set_xf_with(self.key.as_ref(), ttl, |out| {
            rmp_serde::encode::write_named(&mut out.writer(), &self.value)
        })?;
        Ok(self.via.slot())
    }
}

impl<'a, K: AsRef<[u8]>, V: Serialize, E> Set<'a, K, V, E, IfAbsent, &'a mut Batch> {
    /// Put the set in its batch, as for any other; the slot answers whether
    /// it stored.
    pub fn push(self) -> Result<Slot<bool>> {
        let (ttl, early) = (self.ttl, self.early);
        self.via
            .enc
            .add_with(self.key.as_ref(), ttl, early, |out| {
                rmp_serde::encode::write_named(&mut out.writer(), &self.value)
            })?;
        Ok(self.via.slot())
    }
}

impl<'a, K: AsRef<[u8]>, V: Serialize, E> IntoFuture for Set<'a, K, V, E, IfAbsent> {
    type Output = Result<bool>;
    type IntoFuture = Pending<'a, bool>;

    fn into_future(self) -> Self::IntoFuture {
        let key = self.key.as_ref();
        let (ttl, early) = (self.ttl, self.early);
        let encoded = encode_value(self.value, |buf| {
            wire::put_set_xf_key(buf, key, ttl, early);
            Op::Add
        });
        match encoded {
            Ok((op, body)) => self.via.send(key, op, body.into(), bool::reply),
            Err(e) => failed(e),
        }
    }
}

impl<'a, K: AsRef<[u8]>, V: Serialize, E> IntoFuture for Set<'a, K, V, E, Unleased> {
    type Output = Result<()>;
    type IntoFuture = Pending<'a, ()>;

    fn into_future(self) -> Self::IntoFuture {
        store(
            self.via,
            self.key.as_ref(),
            self.value,
            self.ttl,
            self.early,
            None,
        )
    }
}

impl<'a, K: AsRef<[u8]>, V: Serialize, E> IntoFuture for Set<'a, K, V, E, LeaseToken> {
    type Output = Result<bool>;
    type IntoFuture = Pending<'a, bool>;

    fn into_future(self) -> Self::IntoFuture {
        let key = self.key.as_ref();
        let (ttl, early, token) = (self.ttl, self.early, self.lease.get());
        let encoded = encode_value(self.value, |buf| {
            wire::put_lease_set_key(buf, key, token, ttl, early);
            Op::LeaseSet
        });
        match encoded {
            Ok((op, body)) => self.via.send(key, op, body.into(), bool::reply),
            Err(e) => failed(e),
        }
    }
}

/// A SET, or with `ttl` a SETEX, or a SETXF if it has a window; with a
/// `token`, a lease set answering whether it stored, though not here. The
/// value is serialised into a buffer the thread reuses, then the body is
/// one copy of exactly its size.
fn store<'a, V: Serialize>(
    via: Via<'a>,
    key: &[u8],
    value: V,
    ttl: u64,
    early: u32,
    token: Option<LeaseToken>,
) -> Pending<'a, ()> {
    let encoded = encode_value(value, |buf| match (token, ttl, early) {
        (Some(token), ..) => {
            wire::put_lease_set_key(buf, key, token.get(), ttl, early);
            Op::LeaseSet
        }
        (None, 0, _) => {
            wire::put_set_key(buf, key);
            Op::Set
        }
        (None, ttl, 0) => {
            wire::put_set_ex_key(buf, key, ttl);
            Op::SetEx
        }
        (None, ttl, early) => {
            wire::put_set_xf_key(buf, key, ttl, early);
            Op::SetXf
        }
    });
    match encoded {
        // A set's answer is that it was written, whatever its status.
        Ok((op, body)) => via.send(key, op, body.into(), |_, _| Ok(())),
        Err(e) => failed(e),
    }
}
