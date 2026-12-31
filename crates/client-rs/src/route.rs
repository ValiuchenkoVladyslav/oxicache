//! What becomes of a request. It goes to the server that has its key in the zone
//! in use ([`Inner::seat`]), and its answer to the caller. A batch is split over
//! the servers of its keys, and one that fails costs the items it was sent.
//!
//! When the server at an address turns out to be another one by now, or a request
//! was not sent as its connection was lost, it is placed anew. What was sent and
//! not answered is repeated only if it is a read, as a server's share of a batch
//! is if all in it are (see [`Client::finish`](crate::Client::finish)).
//!
//! An *update* (SET, SETEX, SETXF, DEL, GETDEL, EXPIRE) that was not answered may
//! have been made without its server having written it to the invalidation log, or
//! not have been made at all. Either way, what others hold may be out of date. A
//! DEL of the key is then sent to the next server on the ring, which writes that
//! to the log, and every server deletes the key ([`Inner::make_up`]). Repeating a
//! SET might undo what somebody else has set since. Where there is no log only the
//! server itself can delete the key.
//!
//! The TypeScript client's `src/route.ts` does the same.

use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::task::{Context, Poll};

use bytes::{BufMut, Bytes, BytesMut};
use oxicache_wire::{self as wire, MAX_FRAME, Op, Status};

use crate::cluster::Inner;
use crate::cmd::{Decode, Pending};
use crate::node::{Node, unreachable};
use crate::zone::Seat;
use crate::{
    Batch, Body, Cluster, Entry, Error, Failure, Moved, Outcome, Result, Runtime, Started,
};

/// A status and body, as a server answers.
type Answer = (Status, Bytes);

/// What places a request, when it is not the key in its body.
#[derive(Clone)]
pub(crate) enum Via {
    Key,
    /// A TAKE's route, or its first bucket's key.
    Route(Body),
}

/// How often a request looks for its server anew when another one answers at
/// the address, before it is a failure.
const MOVES: usize = 3;

/// How many times servers are asked to delete what an update has left behind.
const TRIES: usize = 16;

/// Whether what a request asked for may have been done although it failed: its
/// answer was lost, or was not one.
fn is_lost(e: &Error) -> bool {
    matches!(
        e,
        Error::Closed
            | Error::InvalidStatus(_)
            | Error::ResponseTooLarge(_)
            | Error::Count { .. }
            | Error::Decode(_)
    )
}

/// Whether a server may not have done what it was asked for, or not have told the
/// others, as opposed to having refused it.
fn is_missed(e: &Error) -> bool {
    unreachable(e) || is_lost(e)
}

/// Whether the other copies of its key are wrong once it is made.
fn is_update(op: Op) -> bool {
    matches!(
        op,
        Op::Set | Op::SetEx | Op::SetXf | Op::Del | Op::GetDel | Op::Expire
    )
}

/// What came of a request that is not sent again by whoever landed it.
type Landing = std::result::Result<Result<Answer>, Moved>;

/// A request on its way to a server.
struct Post {
    seat: Arc<Seat>,
    op: Op,
    started: Started,
}

impl Post {
    fn new(seat: Arc<Seat>, op: Op, body: Body) -> Self {
        let started = seat.node.client.start(Some(seat.who), op, body);
        Self { seat, op, started }
    }

    /// See it through and tell the failure policy how it went. If it comes
    /// back since another server is at the address, the view says so by then.
    /// With `once` it also comes back if its connection was lost before it was
    /// sent.
    async fn land(self, inner: &Inner, once: bool) -> Landing {
        let Self { seat, op, started } = self;
        let client = &seat.node.client;
        match client.finish(started, Some(seat.who), op, once).await {
            Ok(result) => {
                inner.note(&seat.node, &result);
                Ok(result)
            }
            Err(moved) => {
                if !seat.is_there() {
                    inner.moved(&seat.node).await;
                }
                Err(moved)
            }
        }
    }
}

/// A future that is seen through in a task of its own if whoever awaits it stops
/// doing so. `is_awaited` is cleared then: the caller may have gone on to ask
/// something else.
struct Through<F: Future<Output: Send + 'static> + Send + 'static> {
    work: Option<Pin<Box<F>>>,
    begun: bool,
    is_awaited: Arc<AtomicBool>,
    /// That of the cluster: whoever drops this may be outside any.
    runtime: Runtime,
}

impl<F: Future<Output: Send + 'static> + Send + 'static> Through<F> {
    fn new(runtime: &Runtime, work: impl FnOnce(Arc<AtomicBool>) -> F) -> Self {
        let is_awaited = Arc::new(AtomicBool::new(true));
        Self {
            work: Some(Box::pin(work(is_awaited.clone()))),
            begun: false,
            is_awaited,
            runtime: runtime.clone(),
        }
    }
}

impl<F: Future<Output: Send + 'static> + Send + 'static> Future for Through<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        self.begun = true;
        let work = self.work.as_mut().expect("polled after it was done");
        let done = work.as_mut().poll(cx);
        if done.is_ready() {
            self.work = None;
        }
        done
    }
}

impl<F: Future<Output: Send + 'static> + Send + 'static> Drop for Through<F> {
    fn drop(&mut self) {
        if let Some(work) = self.work.take()
            && self.begun
        {
            self.is_awaited.store(false, Relaxed);
            self.runtime.spawn(work);
        }
    }
}

impl Cluster {
    /// One request, boxed: what an awaited builder runs. `key` is the one it
    /// is about, or for a TAKE the one that places it.
    pub(crate) fn send<'a, T: 'a>(
        &'a self,
        key: &[u8],
        op: Op,
        body: Body,
        via: Via,
        decode: Decode<T>,
    ) -> Pending<'a, T> {
        let seat = self.inner.seat(key);
        if is_update(op) {
            return Box::pin(self.update(seat, op, body, decode));
        }
        match seat {
            Some(seat) => Box::pin(self.call(seat, op, body, via, decode)),
            None => Box::pin(self.place(op, body, via, decode)),
        }
    }

    async fn update<T>(
        &self,
        seat: Option<Arc<Seat>>,
        op: Op,
        body: Body,
        decode: Decode<T>,
    ) -> Result<T> {
        let inner = self.inner.clone();
        let work = |is_awaited| inner.update(seat, op, body, is_awaited);
        let (status, body) = Through::new(self.inner.runtime(), work).await?;
        decode(status, body)
    }

    async fn call<T>(
        &self,
        seat: Arc<Seat>,
        op: Op,
        body: Body,
        via: Via,
        decode: Decode<T>,
    ) -> Result<T> {
        let post = Post::new(seat, op, body);
        match post.land(&self.inner, false).await {
            Ok(result) => result.and_then(|(status, body)| decode(status, body)),
            Err(Moved(body)) => Box::pin(self.place(op, body, via, decode)).await,
        }
    }

    /// Send a request that has no server yet, or not the right one.
    async fn place<T>(&self, op: Op, mut body: Body, via: Via, decode: Decode<T>) -> Result<T> {
        for _ in 0..MOVES {
            let key = match &via {
                Via::Route(route) => route,
                Via::Key => wire::key_of(op as u8, &body),
            };
            let seat = self.inner.find(key).await?;
            match Post::new(seat, op, body).land(&self.inner, false).await {
                Ok(result) => return result.and_then(|(status, body)| decode(status, body)),
                Err(Moved(unsent)) => body = unsent,
            }
        }
        Err(Error::Closed)
    }

    /// Send every item of `batch` where it would go alone (one request per
    /// server, all at once) and answer each slot in build order.
    ///
    /// A server that fails costs its items, not the batch: the slot of each has
    /// that failure ([`Outcome::get`]), and the others have their answers. So the
    /// call succeeding does not say that every write was made: look at the slots of
    /// writes too. The keys that a server was to update and did not confirm are
    /// deleted, as for a single update (see [`Cluster`]).
    ///
    /// The call itself fails if no server answered its share, with the first
    /// failure, so always if all keys are on one server and that fails. It also
    /// does if a server answered with something else than a reply to each item.
    /// An empty batch asks nobody.
    ///
    /// Items for one key are applied in build order.
    pub async fn batch(&self, batch: Batch) -> Result<Outcome> {
        let n = batch.len();
        if n > wire::MAX_ITEMS {
            return Err(Error::TooManyItems(n));
        }
        let inner = self.inner.clone();
        let body = batch.finish(inner.compress_above)?;
        // Whatever servers it is for: it is one request to who makes it.
        if body.len() > MAX_FRAME {
            return Err(Error::RequestTooLarge(body.len()));
        }
        if n == 0 {
            return Ok(Outcome {
                body: Bytes::new(),
                index: Box::new([]),
                failures: Vec::new(),
            });
        }
        let work = |is_awaited| inner.batch(body, n, is_awaited);
        Through::new(self.inner.runtime(), work).await
    }
}

/// The share of a batch that goes to one server.
struct Parcel {
    seat: Arc<Seat>,
    enc: wire::BatchEncoder,
    /// Where in the batch its items came from.
    items: Vec<u32>,
}

/// An item of a batch: its place there, op and body.
type Item<'a> = (u32, u8, &'a [u8]);

/// The reply to an item of a batch.
type Reply = (u8, Bytes);

/// Items of a batch that were not answered, all for the same reason.
type Failed = (Vec<u32>, Error);

impl Inner {
    /// Make an update, or if it is not known to have been made, at least see that
    /// nothing out of date is left.
    async fn update(
        self: Arc<Self>,
        seat: Option<Arc<Seat>>,
        op: Op,
        mut body: Body,
        is_awaited: Arc<AtomicBool>,
    ) -> Result<Answer> {
        let key = Body::copy(wire::key_of(op as u8, &body));
        let mut seat = match seat {
            Some(seat) => seat,
            None => self.find(&key).await?,
        };
        let mut moves = MOVES;
        let result = loop {
            match Post::new(seat.clone(), op, body).land(&self, true).await {
                Ok(result) => break result,
                // A caller that has gone on may have changed the key since: then it
                // is only to be deleted.
                Err(Moved(unsent)) if moves > 0 && is_awaited.load(Relaxed) => body = unsent,
                Err(Moved(_)) => break Err(Error::Closed),
            }
            moves -= 1;
            seat = self.find(&key).await?;
        };
        match result {
            Err(e) if is_missed(&e) => {
                let mut deleted = Box::pin(self.make_up(&seat, &[&key])).await;
                match deleted.pop().flatten() {
                    Some((status, body)) if op == Op::Del => {
                        Ok((Status::from_u8(status).ok_or(e)?, body))
                    }
                    _ => Err(e),
                }
            }
            result => result,
        }
    }

    /// Have `keys` deleted everywhere after an update of them at `failed` was not
    /// answered: by the next server on the ring, and if that fails too by the one
    /// after it, in the next zone if there is none left in this one. If `failed`
    /// is all there is, it is asked itself, as it is where there is no log. What
    /// the server that did it replied, for each.
    async fn make_up(&self, failed: &Seat, keys: &[&[u8]]) -> Vec<Option<Reply>> {
        let mut replies = vec![None; keys.len()];
        let mut left: Vec<u32> = (0..).take(keys.len()).collect();
        // Those that failed, but `failed` only once it was asked again.
        let mut tried: Vec<Arc<Node>> = Vec::new();
        // Those where another server was than before.
        let mut moved: Vec<Arc<Node>> = Vec::new();
        let has_failed = |tried: &[Arc<Node>], seat: &Seat| {
            !seat.node.is_up() || tried.iter().any(|n| Arc::ptr_eq(n, &seat.node))
        };
        for _ in 0..TRIES {
            self.turned().await;
            let (at, view) = self.view();
            let mut parcels = BTreeMap::new();
            let mut nowhere = Vec::new();
            for i in std::mem::take(&mut left) {
                let key = keys[i as usize];
                // It may be at another address by now.
                let is_it =
                    |seat: &Seat| seat.name == failed.name && seat.node.zone == failed.node.zone;
                let another =
                    |seat: &Seat| seat.has_log && !is_it(seat) && !has_failed(&tried, seat);
                let next = match failed.has_log {
                    true => view.locate(key, another).filter(|(_, s)| another(s)),
                    false => None,
                };
                let itself = || {
                    let mut seats = view.seats.iter().enumerate();
                    seats.find(|(_, s)| is_it(s) && !has_failed(&tried, s))
                };
                match next.or_else(itself) {
                    Some(to) => put(&mut parcels, to, (i, Op::Del as u8, key)),
                    None => nowhere.push(i),
                }
            }
            // The last server may have been dropped just then. Or they all failed, but
            // not often enough for the client to leave the zone: until it does, or
            // one answers, they are asked again.
            if !nowhere.is_empty() {
                let is_up = |n: &Arc<Node>| n.is_up() && view.seat_of(n).is_some();
                if self.is_leaving(at) {
                    left = nowhere;
                } else if self.can_leave() && tried.iter().any(is_up) {
                    tried.clear();
                    left = nowhere;
                }
            }
            for (post, items) in posts(parcels.into_values()) {
                let node = post.seat.node.clone();
                let Ok(answer) = post.land(self, false).await else {
                    // Another server is there by now: that one may be asked, but once.
                    let is_first = !moved.iter().any(|m| Arc::ptr_eq(m, &node));
                    if is_first { &mut moved } else { &mut tried }.push(node);
                    left.extend(items);
                    continue;
                };
                match answer.and_then(|(_, body)| Outcome::of(body, items.len())) {
                    Ok(outcome) => fill(&mut replies, &items, &outcome),
                    Err(_) => {
                        tried.push(node);
                        left.extend(items);
                    }
                }
            }
            if left.is_empty() {
                break;
            }
        }
        #[cfg(feature = "tracing")]
        if replies.iter().any(Option::is_none) {
            tracing::warn!("an update was not confirmed, and could not be made up for");
        }
        replies
    }

    /// A batch of `n` items in as many parcels as it takes.
    async fn batch(
        self: Arc<Self>,
        body: Bytes,
        n: usize,
        is_awaited: Arc<AtomicBool>,
    ) -> Result<Outcome> {
        self.turned().await;
        // Where every item goes, before anything is re-encoded: a batch whose
        // keys all land on one server is sent exactly as it was built.
        if let Some(seat) = self.whole(&body)? {
            let post = Post::new(seat.clone(), Op::Batch, body.clone().into());
            match post.land(&self, true).await {
                Ok(result) => {
                    let outcome = result.and_then(|(_, body)| Outcome::of(body, n));
                    let Err(e) = outcome else { return outcome };
                    let items: Vec<_> = (0..).take(n).collect();
                    let mut replies = vec![None; n];
                    Box::pin(self.not_answered(&seat, &body, &items, e, &mut replies)).await?;
                    return merged(&replies, Vec::new());
                }
                Err(Moved(_)) if is_awaited.load(Relaxed) => {}
                Err(Moved(_)) => {
                    let keys = updated(&body).collect::<Vec<_>>();
                    Box::pin(self.make_up(&seat, &keys)).await;
                    return Err(Error::Closed);
                }
            }
        }
        Box::pin(self.split(&body, n, is_awaited)).await
    }

    /// The one server that has every key in `body`, if there is one.
    fn whole(&self, body: &[u8]) -> Result<Option<Arc<Seat>>> {
        let (_, view) = self.view();
        let mut only: Option<&Arc<Seat>> = None;
        for (op, item) in wire::frames(body)? {
            // An item that does not parse routes by its whole body, so that the
            // server it lands on refuses it.
            let Some((_, seat)) = self.seat_in(&view, wire::key_of(op, item)) else {
                return Ok(None);
            };
            if only.is_some_and(|only| !Arc::ptr_eq(only, seat)) {
                return Ok(None);
            }
            only = Some(seat);
        }
        Ok(only.filter(|_| !self.is_out()).cloned())
    }

    /// A batch in a parcel for each server.
    async fn split(&self, body: &[u8], n: usize, is_awaited: Arc<AtomicBool>) -> Result<Outcome> {
        let items = wire::frames(body)?;
        let mut left: Vec<Item<'_>> = (0..)
            .zip(items)
            .map(|(i, (op, item))| (i, op, item))
            .collect();
        let mut replies = vec![None; n];
        let mut failures: Vec<Failed> = Vec::new();
        let mut moves = MOVES;
        while !left.is_empty() {
            self.turned().await;
            let (_, view) = self.view();
            let mut parcels = BTreeMap::new();
            let mut nowhere = Vec::new();
            for item in left.drain(..) {
                let to = self.seat_in(&view, wire::key_of(item.1, item.2));
                match to.filter(|_| !self.is_out()) {
                    Some(to) => put(&mut parcels, to, item),
                    None => nowhere.push(item.0),
                }
            }
            if !nowhere.is_empty() {
                failures.push((nowhere, self.no_seat().await));
            }
            // Every server is waited for even after one fails: each is applying
            // its share.
            let mut again: Vec<u32> = Vec::new();
            for (post, items) in posts(parcels.into_values()) {
                let seat = post.seat.clone();
                let e = match post.land(self, true).await {
                    Ok(answer) => {
                        match answer.and_then(|(_, body)| Outcome::of(body, items.len())) {
                            Ok(outcome) => {
                                fill(&mut replies, &items, &outcome);
                                continue;
                            }
                            Err(e) => e,
                        }
                    }
                    Err(Moved(_)) if moves > 0 && is_awaited.load(Relaxed) => {
                        again.extend(items);
                        continue;
                    }
                    Err(Moved(_)) => Error::Closed,
                };
                let missed = self.not_answered(&seat, body, &items, e, &mut replies);
                if let Err(e) = missed.await {
                    failures.push((items, e));
                }
            }
            moves = moves.saturating_sub(1);
            if !again.is_empty() {
                again.sort_unstable();
                let items = (0..).zip(wire::frames(body)?);
                left = items
                    .filter(|(i, _)| again.binary_search(i).is_ok())
                    .map(|(i, (op, item))| (i, op, item))
                    .collect();
            }
        }
        let missed: usize = failures.iter().map(|(items, _)| items.len()).sum();
        if missed == n || failures.iter().any(|(_, e)| is_no_reply(e)) {
            return Err(failures.swap_remove(0).1);
        }
        merged(&replies, failures)
    }

    /// The `items` of the batch `body` that went to `seat` were not answered, for
    /// the reason `e`. What they update is deleted, which is the answer to those
    /// that were to do just that. An error if there are others: they have none.
    async fn not_answered(
        &self,
        seat: &Seat,
        body: &[u8],
        items: &[u32],
        e: Error,
        replies: &mut [Option<Reply>],
    ) -> Result<()> {
        if !is_missed(&e) {
            return Err(e);
        }
        let all: Vec<_> = wire::frames(body)?.collect();
        let of = |&i: &u32| (i, all[i as usize]);
        let updates = items.iter().map(of);
        let updates: Vec<_> = updates.filter(|(_, (op, _))| is_update_op(*op)).collect();
        if updates.is_empty() {
            return Err(e);
        }
        let keys: Vec<_> = updates
            .iter()
            .map(|&(_, (op, item))| wire::key_of(op, item))
            .collect();
        let deleted = self.make_up(seat, &keys).await;
        for ((i, (op, _)), reply) in updates.iter().zip(deleted) {
            if *op == Op::Del as u8 {
                replies[*i as usize] = reply;
            }
        }
        match items.iter().all(|&i| replies[i as usize].is_some()) {
            true => Ok(()),
            false => Err(e),
        }
    }
}

/// Whether a server answered a batch with what is no reply to it. That is wrong
/// with more than its items.
fn is_no_reply(e: &Error) -> bool {
    matches!(e, Error::Count { .. } | Error::Decode(_))
}

fn is_update_op(op: u8) -> bool {
    Op::from_u8(op).is_some_and(is_update)
}

/// The keys that a batch updates.
fn updated(body: &[u8]) -> impl Iterator<Item = &[u8]> {
    let items = wire::frames(body).into_iter().flatten();
    let updates = items.filter(|(op, _)| is_update_op(*op));
    updates.map(|(op, item)| wire::key_of(op, item))
}

/// Put an item in the parcel for the server at place `at` of the ring.
fn put(
    parcels: &mut BTreeMap<usize, Parcel>,
    (at, seat): (usize, &Arc<Seat>),
    (i, op, item): Item<'_>,
) {
    let parcel = parcels.entry(at).or_insert_with(|| Parcel {
        seat: seat.clone(),
        enc: wire::BatchEncoder::default(),
        items: Vec::new(),
    });
    parcel.enc.push(op, item);
    parcel.items.push(i);
}

/// Queue every parcel, before any is waited for.
fn posts(parcels: impl Iterator<Item = Parcel>) -> Vec<(Post, Vec<u32>)> {
    parcels
        .map(|parcel| {
            let body = parcel.enc.finish().into();
            (Post::new(parcel.seat, Op::Batch, body), parcel.items)
        })
        .collect()
}

/// Take in the replies to `items`, from the server that had them.
fn fill(replies: &mut [Option<Reply>], items: &[u32], outcome: &Outcome) {
    for (at, &i) in items.iter().enumerate() {
        replies[i as usize] = outcome.reply(at).ok();
    }
}

/// The replies copied into one buffer that the outcome indexes, so slots read as
/// if one server had answered. An item without one is among those that failed.
fn merged(replies: &[Option<Reply>], failures: Vec<Failed>) -> Result<Outcome> {
    let total = replies.iter().flatten().map(|(_, b)| b.len()).sum();
    if total > u32::MAX as usize {
        return Err(Error::ResponseTooLarge(total));
    }
    let mut body = BytesMut::with_capacity(total);
    let mut index: Box<[_]> = replies
        .iter()
        .map(|reply| match reply {
            Some((status, reply)) => {
                let at = body.len() as u32;
                body.put_slice(reply);
                Entry::Reply(*status, at, reply.len() as u32)
            }
            None => Entry::Failed(0),
        })
        .collect();
    for (nth, (items, _)) in (0..).zip(&failures) {
        for &i in items {
            // A delete among them may have been made up for.
            if let Entry::Failed(failure) = &mut index[i as usize] {
                *failure = nth;
            }
        }
    }
    Ok(Outcome {
        body: body.freeze(),
        index,
        failures: failures.into_iter().map(|(_, e)| Failure::of(e)).collect(),
    })
}
