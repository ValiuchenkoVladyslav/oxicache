//! Where every request goes in a cluster of zones, each holding a copy:
//!
//! | op | where it goes |
//! |---|---|
//! | `GET`, `TTL` | own zone; on a miss or a failure, one other |
//! | `LEASEGET` | own zone; another only on a failure |
//! | `SET`, `SETEX`, `SETXF`, `EXPIRE`, `PERSIST` | every zone; waits for the own one |
//! | `DEL` | every zone that is up; waits for all of them |
//! | `LEASESET` | the zone that gave the lease, then as a plain write to the others |
//! | `ADD`, `GETDEL`, `INCR`, `DECR` | the home zone; if that changed the key, a `DEL` to the others |
//! | `TAKE` | the home zone |
//! | `BATCH` | each item as it would go alone |
//!
//! The *own* zone is the one the client was given, or the fastest; the *home*
//! zone the one whose name sorts first, up or not, so that every client has
//! the same. The *other* zone of a read is the home one, or the next by name
//! after it.
//!
//! What a request does not wait for is still queued before the caller goes on,
//! so one caller's requests reach every zone in the order they were made. The
//! writes after a `LEASESET` cannot be, and are left out if the caller went on
//! to change the key ([`Filling`]). Nor can a request that turns out not to have
//! been sent: it is sent again only while its caller waits, and a write to every
//! zone, for the same one to be last in each. The `DEL`s after a change at home,
//! which do no harm behind a later write, are sent once more if their connection
//! was lost.
//!
//! The TypeScript client's `src/route.ts` does the same.

use std::cell::OnceCell;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, Weak};
use std::task::Poll;

use bytes::{BufMut, Bytes, BytesMut};
use oxicache_wire::{self as wire, Op, Status};
use tokio::sync::watch;
use tokio::task::{JoinHandle, JoinSet};

use crate::cluster::{Inner, Seat, View, joined, unreachable as down};
use crate::cmd::{Decode, Pending};
use crate::{Batch, Body, Cluster, Error, Moved, Outcome, Result, Started, ring};

/// A status and body, as a server answers.
type Answer = (Status, Bytes);

/// What places a request, when it is not the key in its body.
#[derive(Clone)]
pub(crate) enum Via {
    Key,
    /// A TAKE's route, or its first bucket's key.
    Route(Body),
    /// The zone that gave the lease, by the hash of its name.
    Lease(u32),
}

/// How often a request looks for its server anew when another one answers at
/// the address, before it is a failure.
const MOVES: usize = 3;

/// The most that is queued to one server with nobody waiting for it, in
/// bytes. Past it, what a server that stopped answering is not told is a write
/// its zone misses, as if it were down.
const BEHIND_MAX: usize = 64 << 20;

/// What a queued request takes besides its body, about.
const REQUEST_SIZE: usize = 256;

/// The hash a [`LeaseToken`](crate::LeaseToken) knows a zone by.
fn zone_hash(name: &str) -> u32 {
    ring::hash(name.as_bytes())
}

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

/// The LEASESETs under way, by key: their value is still to be written to the
/// other zones, behind whatever this client asks for the key meanwhile, which
/// it must not undo there.
///
/// Held for reading while requests are queued to all their zones, and for
/// writing while a LEASESET or what follows it is: each comes before the other
/// in every zone, or after it.
#[derive(Default)]
pub(crate) struct Filling(RwLock<Fills>);

/// Held while writes and deletes are queued to all their zones, so that of two
/// for one key the same is last in every zone: a lock for each of 64 parts of
/// the keys, as those of other keys need not wait. Taken before [`Filling`].
pub(crate) struct Turns([Mutex<()>; 64]);

impl Default for Turns {
    fn default() -> Self {
        Self(std::array::from_fn(|_| Mutex::default()))
    }
}

impl Turns {
    /// Every lock `keys` need, in one order for all callers.
    fn of<'a>(&self, keys: impl Iterator<Item = &'a [u8]>) -> Vec<MutexGuard<'_, ()>> {
        let parts = keys.fold(0u64, |parts, key| parts | 1 << (ring::hash(key) % 64));
        let taken = self
            .0
            .iter()
            .enumerate()
            .filter(|(i, _)| parts >> i & 1 == 1);
        taken
            .map(|(_, turn)| turn.lock().unwrap_or_else(PoisonError::into_inner))
            .collect()
    }
}

#[derive(Default)]
struct Fills {
    last: u64,
    keys: HashMap<Box<[u8]>, Vec<Fill>>,
}

struct Fill {
    /// Later ones have higher numbers.
    n: u64,
    /// Whether the lease is of the home zone.
    at_home: bool,
    since: Mutex<Since>,
    /// How many [`Undecided`] there are of it.
    undecided: watch::Sender<usize>,
}

/// A call made since a LEASESET that the home zone has yet to decide, if the
/// lease is another zone's: whether it changes the key, [`Fills::changed`] is
/// told before this is dropped.
struct Undecided(watch::Sender<usize>);

impl Drop for Undecided {
    fn drop(&mut self) {
        self.0.send_modify(|n| *n -= 1);
    }
}

/// What was asked for a key since its LEASESET.
#[derive(Default)]
enum Since {
    #[default]
    Nothing,
    /// This EXPIRE or PERSIST, which the other zones are to have after the
    /// value.
    Touched(Op, Body),
    /// Something that the value is not to be written over.
    Overtaken,
}

impl Fills {
    /// `op` is being queued for `key`. What is handed back is to be kept until
    /// it is known whether that changed the key.
    fn asked(&self, op: Op, key: &[u8], body: &[u8]) -> Vec<Undecided> {
        let mut undecided = Vec::new();
        for fill in self.of(key) {
            let mut since = fill.since();
            match (kind(op as u8), &*since) {
                (Kind::Read, _) | (_, Since::Overtaken) => {}
                // In the zone of the lease it comes after the LEASESET, and is
                // answered after it.
                (Kind::Home, _) if fill.at_home => {}
                (Kind::Home, _) => {
                    fill.undecided.send_modify(|n| *n += 1);
                    undecided.push(Undecided(fill.undecided.clone()));
                }
                _ if matches!(op, Op::Expire | Op::Persist) => {
                    *since = Since::Touched(op, Body::copy(body));
                }
                _ => *since = Since::Overtaken,
            }
        }
        undecided
    }

    /// `key` was changed in the home zone.
    fn changed(&self, key: &[u8]) {
        for fill in self.of(key) {
            *fill.since() = Since::Overtaken;
        }
    }

    fn of(&self, key: &[u8]) -> impl Iterator<Item = &Fill> {
        // Nearly always there are none at all.
        let fills = (!self.keys.is_empty()).then(|| self.keys.get(key));
        fills.flatten().into_iter().flatten()
    }
}

impl Fill {
    fn since(&self) -> MutexGuard<'_, Since> {
        self.since.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Filling {
    fn read(&self) -> RwLockReadGuard<'_, Fills> {
        self.0.read().unwrap_or_else(PoisonError::into_inner)
    }

    /// Queue a LEASESET, which is what `post` does.
    fn begin<T>(&self, key: &[u8], at_home: bool, post: impl FnOnce() -> T) -> (u64, T) {
        let mut fills = self.0.write().unwrap_or_else(PoisonError::into_inner);
        fills.last += 1;
        let n = fills.last;
        fills.keys.entry(key.into()).or_default().push(Fill {
            n,
            at_home,
            since: Mutex::default(),
            undecided: watch::Sender::default(),
        });
        (n, post())
    }

    /// It is answered: if it was `taken`, and unless something came after it,
    /// queue the plain write that `write` does, and then what it is given. If
    /// calls that may have are undecided, their number, to try again at 0.
    fn end(
        &self,
        key: &[u8],
        n: u64,
        taken: bool,
        write: impl FnOnce(Option<(Op, Body)>),
    ) -> Option<watch::Receiver<usize>> {
        let mut fills = self.0.write().unwrap_or_else(PoisonError::into_inner);
        let of_key = fills.keys.get_mut(key)?;
        if taken
            && let Some(fill) = of_key.iter().find(|fill| fill.n == n)
            && !matches!(*fill.since(), Since::Overtaken)
            && *fill.undecided.borrow() > 0
        {
            return Some(fill.undecided.subscribe());
        }
        let mut since = Since::Overtaken;
        // One that was taken goes before all that were made earlier.
        of_key.retain(|fill| {
            if fill.n == n {
                since = std::mem::take(&mut *fill.since());
            }
            fill.n > n || (!taken && fill.n < n)
        });
        if of_key.is_empty() {
            fills.keys.remove(key);
        }
        match since {
            _ if !taken => {}
            Since::Nothing => write(None),
            Since::Touched(op, body) => write(Some((op, body))),
            Since::Overtaken => {}
        }
        None
    }
}

/// A request on its way to a server.
struct Post {
    seat: Arc<Seat>,
    op: Op,
    started: Started,
}

impl Post {
    fn new(seat: &Arc<Seat>, op: Op, body: Body) -> Self {
        let started = seat.node.client.start(Some(seat.who), op, body);
        Self {
            seat: seat.clone(),
            op,
            started,
        }
    }

    /// See it through and tell the failure policy how it went. If it comes
    /// back since another server is at the address, the view says so by then.
    async fn land(
        self,
        inner: &Arc<Inner>,
        once: bool,
    ) -> std::result::Result<Result<Answer>, Moved> {
        let Self { seat, op, started } = self;
        let client = &seat.node.client;
        match client.finish(started, Some(seat.who), op, once).await {
            Ok(result) => {
                inner.note(&seat.node, &result);
                Ok(result)
            }
            Err(moved) => {
                if client.who().is_none_or(|who| who.number != seat.who) {
                    inner.settle().await;
                }
                Err(moved)
            }
        }
    }
}

/// What came of a request to `seat` that no caller waits for, once the failure
/// policy was told, and whether another server is at the address by now. That is
/// no failure: it is up, and dropped it would not get what is sent to it next.
fn unawaited(
    inner: &Weak<Inner>,
    seat: &Seat,
    landed: std::result::Result<Result<Answer>, Moved>,
) -> (Result<Answer>, bool) {
    let who = || seat.node.client.who();
    let moved = landed.is_err() && who().is_none_or(|who| who.number != seat.who);
    let result = landed.unwrap_or(Err(Error::Closed));
    if !moved && let Some(inner) = inner.upgrade() {
        inner.note(&seat.node, &result);
    }
    (result, moved)
}

/// The key that places a request.
fn key<'a>(op: Op, body: &'a [u8], via: &'a Via) -> &'a [u8] {
    match via {
        Via::Route(route) => route,
        Via::Key | Via::Lease(_) => wire::key_of(op as u8, body),
    }
}

impl Inner {
    /// Queue a request to the server of zone `at` that `key` is on, up or
    /// not; an error if the zone has none.
    fn post(&self, view: &View, at: usize, op: Op, body: Body, via: &Via) -> Result<Post> {
        let zone = &view.zones[at];
        let now = || self.now();
        match self.seat(zone, key(op, &body, via), &now) {
            Some((_, seat, _)) => Ok(Post::new(seat, op, body)),
            None => Err(Error::Identity(format!(
                "no server of zone {:?} can be used: they were refused",
                zone.name
            ))),
        }
    }

    /// The answer to a request posted to `zone`. One that was not sent, as its
    /// connection was lost or another server is at the address by now, is
    /// posted anew to whichever has the key, for as long as `caller` waits.
    async fn land(
        self: &Arc<Self>,
        zone: &str,
        post: Result<Post>,
        via: &Via,
        caller: &Waits,
    ) -> Result<Answer> {
        let mut post = post?;
        for _ in 0..MOVES {
            let op = post.op;
            let body = match post.land(self, true).await {
                Ok(result) => return result,
                Err(Moved(body)) => body,
            };
            let view = self.view();
            let Some(at) = view.zones.iter().position(|z| &*z.name == zone) else {
                break;
            };
            let waits = caller.lock();
            if !*waits {
                break;
            }
            post = self.post(&view, at, op, body, via)?;
        }
        Err(Error::Closed)
    }

    /// Have `op` done in zone `at` without waiting for it, unless the zone is
    /// down, and hand back its answer.
    fn behind(
        self: &Arc<Self>,
        view: &View,
        at: usize,
        op: Op,
        body: Body,
        via: &Via,
        ticket: &Arc<Ticket>,
    ) -> Option<JoinHandle<Result<Answer>>> {
        let zone = &view.zones[at];
        let (_, seat, true) = self.seat(zone, key(op, &body, via), &|| self.now())? else {
            return None;
        };
        let size = REQUEST_SIZE + body.len();
        let held = Behind::hold(ticket, seat, size)?;
        let deleted = (op == Op::Del).then(|| Bytes::copy_from_slice(&body));
        let post = Post::new(seat, op, body);
        // Not the cluster itself, which may be dropped before this ends.
        let inner = Arc::downgrade(self);
        Some(tokio::spawn(async move {
            let Post { seat, op, started } = post;
            let client = &seat.node.client;
            // Once: a later write of this caller may have overtaken it.
            let landed = client.finish(started, Some(seat.who), op, true).await;
            let (result, moved) = unawaited(&inner, &seat, landed);
            if let Some(key) = deleted
                && result.as_ref().is_err_and(down)
                && let Some(inner) = inner.upgrade()
            {
                if moved {
                    inner.settle().await;
                }
                inner.del_again(held, std::iter::once(&*key), moved, MOVES);
            }
            result
        }))
    }

    /// Delete the copies of `keys`, which were changed at home, once more: the
    /// request that was to do it in the zone of `lost` went with its connection.
    /// Or it was not sent, as the server `moved`, which may happen `again` times
    /// and once after a connection was lost.
    ///
    /// Unlike a write this may come after later ones. If it deletes a copy of
    /// those, that is a miss there, which the home zone answers.
    fn del_again<'a>(
        self: &Arc<Self>,
        lost: Behind,
        keys: impl Iterator<Item = &'a [u8]>,
        moved: bool,
        again: usize,
    ) {
        let again = match (moved, again) {
            (true, _) => again - 1,
            (false, 2..) => 1,
            (false, _) => return,
        };
        let view = self.view();
        let at = view.zones.iter().position(|z| z.name == lost.seat.zone);
        // By now it may be the home zone, whose own changes are not copies.
        let Some(at) = at.filter(|&at| at != HOME) else {
            return;
        };
        let mut parcels = Parcels::default();
        for key in keys {
            let del = (0, Op::Del as u8, key);
            parcels.add(self, &view, at, del, false, &|| self.now());
        }
        // Its room is for those that take its place.
        let ticket = lost.ticket.clone();
        drop(lost);
        for parcel in parcels.0.into_values() {
            self.parcel_behind(&parcel.seat, parcel.enc.finish(), &ticket, again);
        }
    }

    /// Every zone that is up, but `except`.
    fn others(&self, view: &View, except: usize) -> Vec<usize> {
        let now = self.now();
        (0..view.zones.len())
            .filter(|&at| at != except && view.zones[at].is_up(|| now))
            .collect()
    }

    async fn answer(self: &Arc<Self>, op: Op, body: Body, via: Via) -> Result<Answer> {
        let view = self.view();
        if view.zones.is_empty() {
            return Err(nobody());
        }
        match op {
            Op::Get | Op::Ttl | Op::LeaseGet => self.read(&view, op, body, &via).await,
            Op::Set | Op::SetEx | Op::SetXf | Op::Expire | Op::Persist => {
                self.write(view, op, body, &via).await
            }
            Op::Del => self.del(view, body, &via).await,
            Op::LeaseSet => self.lease_set(view, body, via).await,
            _ => self.at_home(view, op, body, via).await,
        }
    }

    async fn at_home(
        self: &Arc<Self>,
        view: Arc<View>,
        op: Op,
        body: Body,
        via: Via,
    ) -> Result<Answer> {
        let del = Body::copy(key(op, &body, &via));
        let (undecided, post) = {
            let fills = self.filling.read();
            let undecided = fills.asked(op, &del, &body);
            (undecided, self.post(&view, HOME, op, body, &via))
        };
        // A bucket is nowhere else.
        let copies = op != Op::Take && !self.others(&view, HOME).is_empty();
        if !copies && undecided.is_empty() {
            let zone = &view.zones[HOME].name;
            return self.land(zone, post, &via, &Waits::default()).await;
        };
        // On its own: a caller that stops waiting must not leave the copies.
        let (inner, ticket, caller) = (self.clone(), Ticket::new(self), Caller::default());
        let waits = caller.0.clone();
        let all = tokio::spawn(async move {
            let zone = &view.zones[HOME].name;
            let result = inner.land(zone, post, &via, &waits).await;
            let changed = match &result {
                Ok((status, _)) => *status == Status::Ok,
                Err(e) => is_lost(e),
            };
            if changed {
                // Behind every write that is ahead of the change at home.
                let _turn = inner.turns.of(std::iter::once(&*del));
                inner.filling.read().changed(&del);
                for at in inner.others(&view, HOME) {
                    inner.behind(&view, at, Op::Del, del.clone(), &Via::Key, &ticket);
                }
            }
            drop(undecided);
            result
        });
        joined(all.await)?
    }

    async fn read(self: &Arc<Self>, view: &View, op: Op, body: Body, via: &Via) -> Result<Answer> {
        let own = self.own(view);
        let mut from = own;
        let waits = Waits::default();
        let post = self.post(view, own, op, body.clone(), via);
        let mut answer = self.land(&view.zones[own].name, post, via, &waits).await;
        let again = match &answer {
            Err(e) => down(e),
            Ok((status, _)) => *status == Status::NotFound && op != Op::LeaseGet,
        };
        if again && let Some(other) = self.other(view, own) {
            let post = self.post(view, other, op, body, via);
            let zone = &view.zones[other].name;
            let second = self.land(zone, post, via, &waits).await;
            // One that failed as well says nothing more than the first.
            if second.is_ok() {
                (from, answer) = (other, second);
            }
        }
        let (status, mut body) = answer?;
        if status == Status::Lease {
            // Which zone it is from, for the LEASESET.
            let mut token = BytesMut::from(body);
            token.put_u32_le(zone_hash(&view.zones[from].name));
            body = token.freeze();
        }
        Ok((status, body))
    }

    async fn write(
        self: &Arc<Self>,
        mut view: Arc<View>,
        op: Op,
        body: Body,
        via: &Via,
    ) -> Result<Answer> {
        for _ in 0..MOVES {
            if view.zones.is_empty() {
                // It was not when this began: DNS names others by now.
                return Err(nobody());
            }
            let own = self.own(&view);
            let (post, mut behind) = {
                let _turn = self.turns.of(std::iter::once(key(op, &body, via)));
                let fills = self.filling.read();
                fills.asked(op, key(op, &body, via), &body);
                let post = self.post(&view, own, op, body.clone(), via)?;
                let others = self.others(&view, own).into_iter();
                let ticket = Ticket::new(self);
                let behind =
                    others.map(|at| (at, self.behind(&view, at, op, body.clone(), via, &ticket)));
                (post, behind.collect::<Vec<_>>())
            };
            let Ok(answer) = post.land(self, true).await else {
                // Not sent, and a later write may be there by now: to be last
                // in every zone or in none, it goes to all of them again.
                view = self.view();
                continue;
            };
            let answer = answer?;
            // The own zone does not have what a read would find in the other: a
            // counter, say, which only the home zone keeps.
            if answer.0 == Status::NotFound
                && let Some(other) = self.other(&view, own)
                && let Some(at) = behind.iter().position(|(at, _)| *at == other)
                && let Some(second) = behind.swap_remove(at).1
                && let Ok(Ok(second)) = joined(second.await)
            {
                return Ok(second);
            }
            return Ok(answer);
        }
        Err(Error::Closed)
    }

    async fn del(self: &Arc<Self>, mut view: Arc<View>, body: Body, via: &Via) -> Result<Answer> {
        let mut deleted = (Status::NotFound, Bytes::new());
        // The zones it was not sent to at first, which have to confirm it even
        // if they are down by now.
        let mut owing: Vec<Box<str>> = Vec::new();
        for _ in 0..MOVES {
            let mut zones = self.others(&view, usize::MAX);
            for name in owing.drain(..) {
                match view.zones.iter().position(|z| z.name == name) {
                    Some(at) if zones.contains(&at) => {}
                    Some(at) => zones.push(at),
                    None => return Err(Error::Closed),
                }
            }
            if zones.is_empty() {
                zones.push(self.own(&view));
            }
            let mut tasks = JoinSet::new();
            {
                let _turn = self.turns.of(std::iter::once(key(Op::Del, &body, via)));
                let fills = self.filling.read();
                fills.asked(Op::Del, key(Op::Del, &body, via), &body);
                for at in zones {
                    let post = self.post(&view, at, Op::Del, body.clone(), via);
                    let inner = self.clone();
                    tasks.spawn(async move {
                        match post {
                            Ok(post) => (at, post.land(&inner, true).await),
                            Err(e) => (at, Ok(Err(e))),
                        }
                    });
                }
            }
            // Every one is waited for: the one that fails may not be the last
            // to delete it.
            let mut failed = None;
            while let Some(result) = tasks.join_next().await {
                match joined(result)? {
                    (_, Ok(Ok(answer))) if answer.0 == Status::NotFound => {}
                    (_, Ok(Ok(answer))) => deleted = answer,
                    (_, Ok(Err(e))) => _ = failed.get_or_insert(e),
                    (at, Err(Moved(_))) => owing.push(view.zones[at].name.clone()),
                }
            }
            if let Some(e) = failed {
                return Err(e);
            }
            if owing.is_empty() {
                return Ok(deleted);
            }
            // As in `write`.
            view = self.view();
        }
        Err(Error::Closed)
    }

    async fn lease_set(self: &Arc<Self>, view: Arc<View>, body: Body, via: Via) -> Result<Answer> {
        let Via::Lease(hash) = via else {
            unreachable!("a lease is stored by its token");
        };
        let given = |z: &crate::cluster::Zone| zone_hash(&z.name) == hash;
        let at = match view.zones.iter().position(given) {
            Some(at) => at,
            // A token that was not a client's.
            None if hash == 0 => self.own(&view),
            // The zone is gone, and its leases with it.
            None => return Ok((Status::NotFound, Bytes::new())),
        };
        let others = self.others(&view, at);
        if others.is_empty() {
            let post = self.post(&view, at, Op::LeaseSet, body, &via);
            let zone = &view.zones[at].name;
            return self.land(zone, post, &via, &Waits::default()).await;
        }
        // Without the lease, and with the value as it is.
        let l = wire::lease_set_body(&body)?;
        let (op, plain) = plain_set(l.key, l.value, l.ttl_ms, l.early_ms);
        let post = || self.post(&view, at, Op::LeaseSet, body.clone(), &via);
        let (fill, post) = self.filling.begin(l.key, at == HOME, post);
        // On its own, as above.
        let (inner, ticket, caller) = (self.clone(), Ticket::new(self), Caller::default());
        let waits = caller.0.clone();
        let all = tokio::spawn(async move {
            let zone = &view.zones[at].name;
            let result = inner.land(zone, post, &via, &waits).await;
            let taken = matches!(result, Ok((Status::Ok, _)));
            let key = wire::key_of(op as u8, &plain);
            let write = |after: Option<(Op, Body)>| {
                for &at in &others {
                    inner.behind(&view, at, op, plain.clone(), &Via::Key, &ticket);
                    if let Some((op, body)) = &after {
                        inner.behind(&view, at, *op, body.clone(), &Via::Key, &ticket);
                    }
                }
            };
            while let Some(mut undecided) = inner.filling.end(key, fill, taken, write) {
                let _ = undecided.wait_for(|&n| n == 0).await;
            }
            result
        });
        joined(all.await)?
    }
}

/// The zone whose name sorts first.
const HOME: usize = 0;

/// No server ever said who it is.
fn nobody() -> Error {
    Error::Identity("no server of the cluster has said who it is yet".into())
}

/// The SET, SETEX or SETXF that stores what a LEASESET did.
fn plain_set(key: &[u8], value: &[u8], ttl: u64, early: u32) -> (Op, Body) {
    match (ttl, early) {
        (0, _) => (Op::Set, wire::encode_set(key, value).into()),
        (ttl, 0) => (Op::SetEx, wire::encode_set_ex(key, value, ttl).into()),
        (ttl, early) => (
            Op::SetXf,
            wire::encode_set_xf(key, value, ttl, early).into(),
        ),
    }
}

/// A request nobody waits for, counted against its server's share until it is
/// done.
struct Behind {
    seat: Arc<Seat>,
    size: usize,
    /// What `flush` waits for: its own, or that of the call it is of.
    ticket: Arc<Ticket>,
}

/// What is under way with nobody waiting for it, by number.
#[derive(Default)]
pub(crate) struct Tickets {
    next: u64,
    open: BTreeSet<u64>,
}

/// One number of [`Tickets`], under way until this is dropped.
struct Ticket(u64, watch::Sender<Tickets>);

impl Ticket {
    fn new(inner: &Inner) -> Arc<Self> {
        let mut n = 0;
        inner.behind.send_modify(|t| {
            n = t.next;
            t.next += 1;
            t.open.insert(n);
        });
        Arc::new(Self(n, inner.behind.clone()))
    }
}

impl Drop for Ticket {
    fn drop(&mut self) {
        self.1.send_modify(|t| _ = t.open.remove(&self.0));
    }
}

impl Behind {
    /// `None` if the server has too much queued already.
    fn hold(ticket: &Arc<Ticket>, seat: &Arc<Seat>, size: usize) -> Option<Self> {
        let queued = &seat.node.behind;
        let before = queued.fetch_add(size, Relaxed);
        // One that is larger than the limit goes when nothing else is there.
        if before > 0 && before + size > BEHIND_MAX {
            queued.fetch_sub(size, Relaxed);
            #[cfg(feature = "tracing")]
            tracing::warn!(server = %seat.name, zone = %seat.zone, "a write was left out: too many are queued");
            return None;
        }
        Some(Self {
            seat: seat.clone(),
            size,
            ticket: ticket.clone(),
        })
    }
}

impl Drop for Behind {
    fn drop(&mut self) {
        self.seat.node.behind.fetch_sub(self.size, Relaxed);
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
        match self.only(key, op) {
            Some(seat) => Box::pin(self.call(seat, op, body, via, decode)),
            None => Box::pin(self.across(op, body, via, decode)),
        }
    }

    /// The server a request goes to in a cluster of one zone, where that is
    /// all there is to it. A lease has to know its zone even so.
    fn only(&self, key: &[u8], op: Op) -> Option<Arc<Seat>> {
        let inner = &self.inner;
        inner.with_view(|view| match &*view.zones {
            [zone] if !matches!(op, Op::LeaseGet | Op::LeaseSet) => {
                let (_, seat, _) = inner.seat(zone, key, &|| inner.now())?;
                Some(seat.clone())
            }
            _ => None,
        })
    }

    async fn call<T>(
        &self,
        seat: Arc<Seat>,
        op: Op,
        body: Body,
        via: Via,
        decode: Decode<T>,
    ) -> Result<T> {
        match Post::new(&seat, op, body).land(&self.inner, false).await {
            Ok(result) => result.and_then(|(status, body)| decode(status, body)),
            Err(Moved(body)) => Box::pin(self.across(op, body, via, decode)).await,
        }
    }

    async fn across<T>(&self, op: Op, body: Body, via: Via, decode: Decode<T>) -> Result<T> {
        let (status, body) = self.inner.answer(op, body, via).await?;
        decode(status, body)
    }

    /// Wait until every zone has answered the writes and deletes that calls
    /// made so far did not wait for: before a process that wrote something
    /// ends, say. A zone that failed one has missed it all the same. Those of
    /// a call that was given up are included, but not what that waited for
    /// itself, such as a set in the client's own zone.
    pub async fn flush(&self) {
        let mut behind = self.inner.behind.subscribe();
        // The sender is in `self`.
        let next = behind.borrow().next;
        let _ = behind
            .wait_for(|t| t.open.first().is_none_or(|&n| n >= next))
            .await;
    }

    /// Send every item of `batch` where it would go alone (one request per
    /// server, all at once) and answer each slot in build order.
    ///
    /// The call fails if any request does whose answer it needs: with one
    /// zone, that of any server. That is all-or-nothing about the servers, not
    /// the writes: those that answered have applied their share. An empty
    /// batch asks nobody.
    ///
    /// Items for one key are applied in build order. With several zones an
    /// item may have to wait for what came of an earlier one for the same key
    /// (a get after an incr, say), which takes the batch another round trip.
    pub async fn batch(&self, batch: Batch) -> Result<Outcome> {
        let n = batch.len();
        if n > wire::MAX_ITEMS {
            return Err(Error::TooManyItems(n));
        }
        let inner = &self.inner;
        let body = batch.finish(inner.compress_above)?;
        if n == 0 {
            return Ok(Outcome {
                body: Bytes::new(),
                index: Box::new([]),
            });
        }
        let view = inner.view();
        if view.zones.len() == 1 {
            // Where every item goes, before anything is re-encoded: a batch
            // whose keys all land on one server is sent exactly as it was
            // built.
            if let Some(seat) = inner.whole(&view, &body)? {
                return match Post::new(&seat, Op::Batch, body.into())
                    .land(inner, false)
                    .await
                {
                    Ok(result) => Outcome::of(result?.1, n),
                    Err(Moved(body)) => Box::pin(inner.batch(&body)).await,
                };
            }
        }
        if view.zones.len() == 1 {
            return inner.batch(&body).await;
        }
        // On its own: a caller that stops waiting must not leave copies of
        // what it changed at home. But first from here, for it to be queued
        // before what the caller asks next.
        let caller = Caller::default();
        let (inner, waits) = (inner.clone(), caller.0.clone());
        let ticket = Ticket::new(&inner);
        let mut work = Box::pin(async move { inner.staged(&body, &waits, &ticket).await });
        let begun = std::future::poll_fn(|cx| Poll::Ready(work.as_mut().poll(cx)));
        match begun.await {
            Poll::Ready(outcome) => outcome,
            Poll::Pending => joined(tokio::spawn(work).await)?,
        }
    }
}

/// Whether a call's caller still waits for it. One that does not may have gone
/// on to ask something else, and nothing more of the call is sent then but what
/// its changes at home take.
struct Waits(Mutex<bool>);

impl Default for Waits {
    fn default() -> Self {
        Self(Mutex::new(true))
    }
}

impl Waits {
    /// Held while something is queued: before what the caller asks next.
    fn lock(&self) -> MutexGuard<'_, bool> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The caller's side of [`Waits`].
#[derive(Default)]
struct Caller(Arc<Waits>);

impl Drop for Caller {
    fn drop(&mut self) {
        *self.0.lock() = false;
    }
}

/// What the requests of one stage of a batch have in common.
struct Errand {
    waits: Arc<Waits>,
    ticket: Arc<Ticket>,
    /// The items for a key that another one changes at home. Only their own
    /// zones get them again if they were not sent: at home that would undo it.
    settled: HashSet<u32>,
    /// Whether any did, and so perhaps after a later write that the other zones
    /// have.
    settled_again: AtomicBool,
    undecided: Mutex<Vec<Undecided>>,
}

/// The share of a batch that goes to one server.
struct Parcel {
    zone: usize,
    seat: Arc<Seat>,
    enc: wire::BatchEncoder,
    /// Where in the batch its items came from.
    items: Vec<u32>,
    /// Whether an answer in it is waited for.
    awaited: bool,
}

/// The shares of a batch, by zone and server.
#[derive(Default)]
struct Parcels(BTreeMap<(usize, usize), Parcel>);

impl Parcels {
    /// Put item `i` in the parcel for the server of zone `zone` that has its
    /// key. `false` if the zone has none.
    fn add(
        &mut self,
        inner: &Inner,
        view: &View,
        zone: usize,
        (i, op, item): (u32, u8, &[u8]),
        awaited: bool,
        now: &impl Fn() -> u64,
    ) -> bool {
        // An item that does not parse routes by its whole body, so that the
        // server it lands on refuses it.
        let key = wire::key_of(op, item);
        let Some((at, seat, _)) = inner.seat(&view.zones[zone], key, now) else {
            return false;
        };
        let parcel = self.0.entry((zone, at)).or_insert_with(|| Parcel {
            zone,
            seat: seat.clone(),
            enc: wire::BatchEncoder::default(),
            items: Vec::new(),
            awaited: false,
        });
        parcel.enc.push(op, item);
        parcel.items.push(i);
        parcel.awaited |= awaited;
        true
    }
}

/// What came of the items of a batch in each zone they were sent to.
struct Replies {
    /// The items' replies from the first zone, then from the second, ...
    got: Vec<Option<(u8, Bytes)>>,
    items: usize,
    /// The items that failed somewhere after they may have been done there.
    lost: HashSet<u32>,
    failed: Option<Error>,
}

impl Replies {
    fn new(view: &View, items: usize) -> Self {
        Self {
            got: vec![None; view.zones.len() * items],
            items,
            lost: HashSet::new(),
            failed: None,
        }
    }

    fn at(&self, zone: usize, item: u32) -> Option<&(u8, Bytes)> {
        self.got[zone * self.items + item as usize].as_ref()
    }

    /// Take in what comes of the parcels `sent`.
    async fn collect(&mut self, mut sent: JoinSet<Vec<Landed>>) {
        // Every server is waited for even after one fails: each is applying
        // its share.
        while let Some(landed) = sent.join_next().await {
            let landed = match joined(landed) {
                Ok(landed) => landed,
                Err(e) => {
                    self.failed.get_or_insert(e);
                    continue;
                }
            };
            for (zone, items, result) in landed {
                let read = result.and_then(|body| {
                    let n = items.len();
                    let outcome = Outcome::of(body, n)?;
                    for (&i, &(status, at, len)) in items.iter().zip(&outcome.index) {
                        let (at, len) = (at as usize, len as usize);
                        let body = outcome.body.slice(at..at + len);
                        self.got[zone * self.items + i as usize] = Some((status, body));
                    }
                    Ok(())
                });
                if let Err(e) = read {
                    if is_lost(&e) {
                        self.lost.extend(&items);
                    }
                    self.failed.get_or_insert(e);
                }
            }
        }
    }
}

/// What an awaited parcel came to: its zone, its items, and their replies.
type Landed = (usize, Vec<u32>, Result<Bytes>);

impl Inner {
    /// The one server of a cluster of one zone that has every key in `body`,
    /// if there is one.
    fn whole(&self, view: &View, body: &Bytes) -> Result<Option<Arc<Seat>>> {
        // One clock reading serves the whole batch, taken only if some server
        // is out of the ring.
        let clock = OnceCell::new();
        let now = || *clock.get_or_init(|| self.now());
        let mut only: Option<(usize, &Arc<Seat>)> = None;
        for (op, item) in wire::frames(body)? {
            let Some((at, seat, _)) = self.seat(&view.zones[0], wire::key_of(op, item), &now)
            else {
                return Ok(None);
            };
            if only.is_some_and(|(first, _)| first != at) {
                return Ok(None);
            }
            only = Some((at, seat));
        }
        Ok(only.map(|(_, seat)| seat.clone()))
    }

    /// A batch in as many parcels as it takes.
    async fn batch(self: &Arc<Self>, body: &[u8]) -> Result<Outcome> {
        self.staged(body, &Arc::default(), &Ticket::new(self)).await
    }

    /// The same, for as long as `waits` says that its caller does.
    async fn staged(
        self: &Arc<Self>,
        body: &[u8],
        waits: &Arc<Waits>,
        ticket: &Arc<Ticket>,
    ) -> Result<Outcome> {
        let items: Vec<(u8, &[u8])> = wire::frames(body)?.collect();
        let mut answers: Vec<(u8, Bytes)> = Vec::with_capacity(items.len());
        while answers.len() < items.len() {
            let start = answers.len();
            let view = self.view();
            let end = start + stage(&items[start..], view.zones.len() > 1);
            self.stage(&view, &items[start..end], waits, ticket, &mut answers)
                .await?;
        }
        // Copied into one buffer the outcome indexes, so slots read as if one
        // server had answered.
        let total = answers.iter().map(|(_, b)| b.len()).sum();
        if total > u32::MAX as usize {
            return Err(Error::ResponseTooLarge(total));
        }
        let mut merged = BytesMut::with_capacity(total);
        let index = answers
            .iter()
            .map(|(status, body)| {
                let at = merged.len() as u32;
                merged.put_slice(body);
                (*status, at, body.len() as u32)
            })
            .collect();
        Ok(Outcome {
            body: merged.freeze(),
            index,
        })
    }

    /// Items of which none depends on what comes of another: they all go out
    /// at once, and `answers` gets theirs.
    async fn stage(
        self: &Arc<Self>,
        view: &View,
        items: &[(u8, &[u8])],
        waits: &Arc<Waits>,
        ticket: &Arc<Ticket>,
        answers: &mut Vec<(u8, Bytes)>,
    ) -> Result<()> {
        if view.zones.is_empty() {
            return Err(nobody());
        }
        let own = self.own(view);
        let other = self.other(view, own);
        let up = self.others(view, usize::MAX);
        let all = || (0u32..).zip(items).map(|(i, &(op, item))| (i, op, item));
        let parcels = {
            let clock = OnceCell::new();
            let now = || *clock.get_or_init(|| self.now());
            let mut parcels = Parcels::default();
            for item in all() {
                let mut to = |zone, awaited| {
                    if parcels.add(self, view, zone, item, awaited, &now) {
                        Ok(())
                    } else {
                        Err(Error::Identity(format!(
                            "no server of zone {:?} can be used: they were refused",
                            view.zones[zone].name
                        )))
                    }
                };
                match kind(item.1) {
                    Kind::Read => to(own, true)?,
                    Kind::Home => to(HOME, true)?,
                    Kind::Write => {
                        to(own, true)?;
                        // EXPIRE and PERSIST may need what the other says.
                        let asks = matches!(Op::from_u8(item.1), Some(Op::Expire | Op::Persist));
                        for &zone in up.iter().filter(|&&zone| zone != own) {
                            to(zone, asks && other == Some(zone))?;
                        }
                    }
                    Kind::Del if up.is_empty() => to(own, true)?,
                    Kind::Del => {
                        for &zone in &up {
                            to(zone, true)?;
                        }
                    }
                }
            }
            parcels
        };
        let mut at_home = HashSet::new();
        let homes = all().filter(|&(_, op, _)| matches!(kind(op), Kind::Home));
        at_home.extend(homes.map(|(_, op, item)| wire::key_of(op, item)));
        let settled = all().filter(|(_, op, item)| at_home.contains(wire::key_of(*op, item)));
        let errand = Arc::new(Errand {
            waits: waits.clone(),
            ticket: ticket.clone(),
            settled: settled.map(|(i, ..)| i).collect(),
            settled_again: AtomicBool::new(false),
            undecided: Mutex::default(),
        });
        let mut replies = Replies::new(view, items.len());
        let sent = self.queue(view, items, parcels, &errand, MOVES);
        replies.collect(sent.ok_or(Error::Closed)?).await;

        // Reads that found nothing in the own zone ask the other.
        let missed = |r: Option<&(u8, Bytes)>| r.is_none_or(|(s, _)| *s == Status::NotFound as u8);
        if let Some(other) = other {
            let mut parcels = Parcels::default();
            let now = || self.now();
            for item in all().filter(|item| matches!(kind(item.1), Kind::Read)) {
                if missed(replies.at(own, item.0)) {
                    parcels.add(self, view, other, item, true, &now);
                }
            }
            if !parcels.0.is_empty() {
                let sent = self.dispatch(view, parcels, &errand, MOVES);
                replies.collect(sent).await;
            }
        }

        // What changed at home is gone from the other zones.
        let settled_again = errand.settled_again.load(Relaxed);
        let mut parcels = Parcels::default();
        let mut deleted = Vec::new();
        let start = answers.len();
        let mut lost = false;
        for (i, op, item) in all() {
            let at = |zone: usize| replies.at(zone, i);
            let first = |zones: &mut dyn Iterator<Item = usize>| {
                let mut found = None;
                for zone in zones {
                    let reply = at(zone);
                    if !missed(reply) {
                        return reply;
                    }
                    found = found.or(reply);
                }
                found
            };
            let answer = match kind(op) {
                Kind::Home => at(HOME),
                Kind::Read => first(&mut std::iter::once(own).chain(other)),
                // The own zone has to have it, whatever the others say.
                Kind::Write => at(own).and_then(|_| first(&mut std::iter::once(own).chain(other))),
                Kind::Del if up.is_empty() => at(own),
                Kind::Del if up.iter().all(|&zone| at(zone).is_some()) => {
                    first(&mut up.iter().copied())
                }
                Kind::Del => None,
            };
            let changed = match answer {
                Some((status, _)) => *status == Status::Ok as u8,
                None => replies.lost.contains(&i),
            } || settled_again;
            if matches!(kind(op), Kind::Home) && changed {
                let key = wire::key_of(op, item);
                deleted.push(key);
                for &zone in up.iter().filter(|&&zone| zone != HOME) {
                    let del = (i, Op::Del as u8, key);
                    parcels.add(self, view, zone, del, false, &|| self.now());
                }
            }
            match answer {
                Some(answer) => answers.push(answer.clone()),
                None => lost = true,
            }
        }
        if !deleted.is_empty() {
            // As in `at_home`; nobody waits for these.
            let _turns = self.turns.of(deleted.iter().copied());
            let fills = self.filling.read();
            deleted.iter().for_each(|key| fills.changed(key));
            for parcel in parcels.0.into_values() {
                self.parcel_behind(&parcel.seat, parcel.enc.finish(), ticket, MOVES);
            }
        }
        if lost {
            answers.truncate(start);
            return Err(replies.failed.unwrap_or(Error::Closed));
        }
        Ok(())
    }

    /// Queue the parcels that `items` were put in, in their turn; `None` if the
    /// caller went on.
    fn queue(
        self: &Arc<Self>,
        view: &View,
        items: &[(u8, &[u8])],
        parcels: Parcels,
        errand: &Arc<Errand>,
        moves: usize,
    ) -> Option<JoinSet<Vec<Landed>>> {
        let waits = errand.waits.lock();
        if !*waits {
            return None;
        }
        // With one zone there is no other to differ from.
        let several = view.zones.len() > 1;
        let changes = |op| several && matches!(kind(op), Kind::Write | Kind::Del);
        let writes = items.iter().filter(|&&(op, _)| changes(op));
        let _turns = self
            .turns
            .of(writes.map(|&(op, item)| wire::key_of(op, item)));
        let fills = self.filling.read();
        for &(op, item) in items {
            if let Some(op) = Op::from_u8(op) {
                let asked = fills.asked(op, wire::key_of(op as u8, item), item);
                if !asked.is_empty() {
                    let undecided = errand.undecided.lock();
                    undecided
                        .unwrap_or_else(PoisonError::into_inner)
                        .extend(asked);
                }
            }
        }
        Some(self.dispatch(view, parcels, errand, moves))
    }

    /// Queue every parcel, and hand back those that are waited for.
    fn dispatch(
        self: &Arc<Self>,
        view: &View,
        parcels: Parcels,
        errand: &Arc<Errand>,
        moves: usize,
    ) -> JoinSet<Vec<Landed>> {
        let mut tasks = JoinSet::new();
        for (_, parcel) in parcels.0 {
            let Parcel {
                zone,
                seat,
                enc,
                items,
                awaited,
            } = parcel;
            let body = enc.finish();
            if !awaited {
                self.parcel_behind(&seat, body, &errand.ticket, 0);
                continue;
            }
            let post = Post::new(&seat, Op::Batch, body.into());
            let (inner, errand) = (self.clone(), errand.clone());
            let name = view.zones[zone].name.clone();
            tasks.spawn(async move {
                let landing = inner.land_parcel(name, zone, post, items, errand, moves);
                landing.await
            });
        }
        tasks
    }

    /// Queue a parcel that nobody waits for. One of deletes alone may be sent
    /// `again`; see [`del_again`](Self::del_again).
    fn parcel_behind(
        self: &Arc<Self>,
        seat: &Arc<Seat>,
        body: Bytes,
        ticket: &Arc<Ticket>,
        again: usize,
    ) {
        let now = self.now();
        if !seat.node.is_up(|| now) {
            return;
        }
        let Some(held) = Behind::hold(ticket, seat, REQUEST_SIZE + body.len()) else {
            return;
        };
        let deleted = (again > 0).then(|| body.clone());
        let post = Post::new(seat, Op::Batch, body.into());
        let inner = Arc::downgrade(self);
        tokio::spawn(async move {
            let Post { seat, op, started } = post;
            let client = &seat.node.client;
            let landed = client.finish(started, Some(seat.who), op, true).await;
            let (result, moved) = unawaited(&inner, &seat, landed);
            if let Some(body) = deleted
                && result.is_err_and(|e| down(&e))
                && let Some(inner) = inner.upgrade()
                && let Ok(items) = wire::frames(&body)
            {
                if moved {
                    inner.settle().await;
                }
                inner.del_again(held, items.map(|(_, key)| key), moved, again);
            }
        });
    }

    /// The answer to a parcel. One that was not sent, as its connection was lost
    /// or its server is another by now, is split anew over those of its zone.
    fn land_parcel(
        self: Arc<Self>,
        name: Box<str>,
        zone: usize,
        post: Post,
        items: Vec<u32>,
        errand: Arc<Errand>,
        moves: usize,
    ) -> Pin<Box<dyn Future<Output = Vec<Landed>> + Send>> {
        // Boxed by type: it calls itself.
        Box::pin(async move {
            let body = match post.land(&self, true).await {
                Ok(result) => return vec![(zone, items, result.map(|(_, body)| body))],
                Err(Moved(body)) => body,
            };
            let Some(mut sent) = self.parcel_again(&name, &body, &items, &errand, moves) else {
                return vec![(zone, items, Err(Error::Closed))];
            };
            let mut landed = Vec::new();
            while let Some(more) = sent.join_next().await {
                // The zones may be others by now, but not to who waits.
                let more = joined(more).into_iter().flatten();
                landed.extend(more.map(|(_, items, result)| (zone, items, result)));
            }
            landed
        })
    }

    /// Queue a parcel for the zone `name` that was not sent once more. Its
    /// writes go to the other zones too, as those of [`write`](Self::write) do.
    fn parcel_again(
        self: &Arc<Self>,
        name: &str,
        body: &[u8],
        items: &[u32],
        errand: &Arc<Errand>,
        moves: usize,
    ) -> Option<JoinSet<Vec<Landed>>> {
        let moves = moves.checked_sub(1)?;
        let view = self.view();
        let at = view.zones.iter().position(|z| &*z.name == name)?;
        let others = self.others(&view, at);
        let frames: Vec<_> = wire::frames(body).ok()?.collect();
        let mut parcels = Parcels::default();
        let now = || self.now();
        for (&(op, item), &i) in frames.iter().zip(items) {
            if !parcels.add(self, &view, at, (i, op, item), true, &now) {
                return None;
            }
            if !matches!(kind(op), Kind::Write | Kind::Del) {
                continue;
            }
            if errand.settled.contains(&i) {
                errand.settled_again.store(true, Relaxed);
            } else {
                for &zone in &others {
                    parcels.add(self, &view, zone, (i, op, item), false, &now);
                }
            }
        }
        self.queue(&view, &frames, parcels, errand, moves)
    }
}

/// How a batch item goes; see the module's table.
#[derive(Clone, Copy)]
enum Kind {
    Read,
    Write,
    Del,
    Home,
}

fn kind(op: u8) -> Kind {
    match Op::from_u8(op) {
        Some(Op::Set | Op::SetEx | Op::SetXf | Op::Expire | Op::Persist) => Kind::Write,
        Some(Op::Del) => Kind::Del,
        Some(Op::Add | Op::GetDel | Op::Incr | Op::Decr) => Kind::Home,
        // A batch has no other items: see `Batch`.
        _ => Kind::Read,
    }
}

/// How many of `items` can go out at once, with several zones or one.
///
/// The items for one key are applied in order, which takes more than sending
/// them in order when an item is not done with its first answer: a read that
/// may go on to another zone must not find there what a later write put, and
/// what follows a change at home must wait for the other zones to be told.
fn stage(items: &[(u8, &[u8])], zones: bool) -> usize {
    if !zones {
        return items.len();
    }
    let (mut read, mut changed) = (HashSet::new(), HashSet::new());
    for (i, &(op, item)) in items.iter().enumerate() {
        let key = wire::key_of(op, item);
        let kind = kind(op);
        let at_home = matches!(kind, Kind::Home);
        // Two in a row at home are in order there, and tell the others alike.
        if changed.contains(key) && !at_home || read.contains(key) && !matches!(kind, Kind::Read) {
            return i;
        }
        match kind {
            Kind::Read => _ = read.insert(key),
            Kind::Home => _ = changed.insert(key),
            Kind::Write | Kind::Del => {}
        }
    }
    items.len()
}
