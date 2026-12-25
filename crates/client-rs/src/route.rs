//! Where every request goes in a cluster of zones, each holding a copy:
//!
//! | op | where it goes |
//! |---|---|
//! | `GET`, `TTL` | own zone; on a miss or a failure, one other |
//! | `LEASEGET` | own zone; on a miss, a `GET` to one other before the caller hears of the lease |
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
//! after it. While the key's server in the own zone is down, the first by name
//! where it is up takes its place ([`Inner::reads`]). Only in the home zone do the
//! neighbours of a server that is down stand in for it.
//!
//! What a read finds in the other zone only is copied into the first, so that an
//! empty server fills up again ([`Inner::copy`]). And what a server has missed is
//! deleted in every zone once it answers again ([`Inner::replay`]).
//!
//! What a request does not wait for is still queued before the caller goes on,
//! so one caller's requests reach every zone in the order they were made. The
//! writes after a `LEASESET` cannot be, and are left out if the caller went on
//! to change the key ([`Filling`]). Nor can a request that turns out not to have
//! been sent: it is sent again only while its caller waits, and a write to every
//! zone, for the same one to be last in each.
//!
//! The TypeScript client's `src/route.ts` does the same.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use bytes::{BufMut, Bytes, BytesMut};
use oxicache_wire::{self as wire, MAX_FRAME, Op, Status};
use parking_lot::{Mutex, MutexGuard, RwLock, RwLockReadGuard};
use tokio::sync::watch;
use tokio::task::{JoinHandle, JoinSet};

use crate::cluster::{Confirm, Inner, Place, Seat, View, joined, unreachable as down};
use crate::cmd::{Decode, Pending};
use crate::missed::{Chunk, Miss, Stamp};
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

/// The longest a copy that a read made is kept, in milliseconds: a delete that
/// another client makes at that moment may miss it. It is asked for again after
/// that, of the zone that has the original.
const COPY_TTL: u64 = 60_000;

/// Until when what had this TTL is there, 0 for no end, if that was `asked` for
/// then; `None` for good.
fn until(asked: Instant, ttl: u64) -> Option<Instant> {
    let until = asked.checked_add(Duration::from_millis(ttl));
    until.filter(|_| ttl > 0)
}

/// How long a copy is kept of what is there `until` then: 1 ms if that is over.
fn copy_ttl(until: Option<Instant>) -> u64 {
    let left = until.map(|until| until.saturating_duration_since(Instant::now()));
    left.map_or(COPY_TTL, |left| {
        left.as_millis().clamp(1, COPY_TTL.into()) as u64
    })
}

/// The most bytes of copies that go out with one request.
const COPIES_SIZE: usize = 1 << 20;

/// How long to wait before a server that is up is told again what it missed.
const REPLAY_GAP: Duration = Duration::from_secs(1);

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

/// Whether a server may not have what it was asked for, as opposed to having
/// refused it.
fn is_missed(e: &Error) -> bool {
    down(e) || is_lost(e)
}

/// Whether it is a write or delete that goes to every zone.
fn is_change(op: u8) -> bool {
    matches!(kind(op), Kind::Write | Kind::Del)
}

/// Whether it is one of those that leave the value as it is.
fn is_touch(op: Op) -> bool {
    matches!(op, Op::Expire | Op::Persist)
}

/// Whether a TTL's answer may be that of a copy, or is that there is nothing.
fn is_brief(status: u8, ttl: &[u8]) -> bool {
    let ttl = || wire::ttl_ms(ttl).is_ok_and(|ms| ms != 0 && ms <= COPY_TTL);
    status == Status::NotFound as u8 || status == Status::Ok as u8 && ttl()
}

/// How long an answer to TTL says is left: an entry without an end has the most.
fn left(status: u8, ttl: &[u8]) -> u64 {
    match (status == Status::Ok as u8, wire::ttl_ms(ttl)) {
        (true, Ok(ms)) => ms.wrapping_sub(1).saturating_add(1),
        _ => 0,
    }
}

/// A key that is written or deleted, and the TTL in milliseconds of the value it
/// is set to: 0 for one that has none, and for what sets no value.
type Change<'a> = (&'a [u8], u64);

fn change_of(op: u8, body: &[u8]) -> Change<'_> {
    let ttl = match Op::from_u8(op) {
        Some(Op::SetEx | Op::SetXf) => wire::any_set_body(op, body).map(|(.., ttl, _)| ttl),
        _ => Ok(0),
    };
    (wire::key_of(op, body), ttl.unwrap_or(0))
}

/// What a request writes or deletes.
fn changes_of(op: Op, body: &[u8]) -> Vec<Change<'_>> {
    if op != Op::Batch {
        return vec![change_of(op as u8, body)];
    }
    let items = wire::frames(body).into_iter().flatten();
    let changes = items.filter(|&(op, _)| is_change(op));
    changes.map(|(op, item)| change_of(op, item)).collect()
}

/// The keys of the values in a request that its server answered but did not
/// take, as they are too large for it, say.
fn untaken<'a>(op: Op, body: &'a [u8], result: &Result<Answer>) -> Vec<&'a [u8]> {
    match result {
        Ok((_, replies)) if op == Op::Batch => {
            // The answer to a write is empty, and a refusal says why: mostly
            // there is nothing to look for.
            let n = replies.first_chunk().map_or(0, |n| u32::from_le_bytes(*n));
            if replies.len() == size_of::<u32>() + n as usize * wire::HEADER_LEN {
                return Vec::new();
            }
            let items = wire::frames(body).into_iter().flatten();
            let replies = wire::frames(replies).into_iter().flatten();
            let refused = items.zip(replies).filter(|((op, _), (status, _))| {
                wire::is_set(*op) && !Status::from_u8(*status).is_some_and(Status::is_answer)
            });
            refused
                .map(|((op, item), _)| wire::key_of(op, item))
                .collect()
        }
        Err(e @ Error::Status { .. }) if !is_missed(e) && wire::is_set(op as u8) => {
            vec![wire::key_of(op as u8, body)]
        }
        _ => Vec::new(),
    }
}

/// Every server that says it is in `zone` was refused.
fn refused_all(zone: &str) -> Error {
    Error::Identity(format!(
        "no server of zone {zone:?} can be used: they were refused"
    ))
}

/// Whether a value is an integer, and so may be a counter. Only the home zone
/// has those, and a copy that was made there would take the counter with it when
/// it expires; so they are copied nowhere.
fn is_integer(value: &[u8]) -> bool {
    matches!(value.first(), Some(0..=0x7f | 0xcc..=0xd3 | 0xe0..))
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
pub(crate) struct Turns([Turn; 64]);

/// On a cache line of its own: these locks are a byte each, and next to each
/// other those of different keys would hold up each other's callers as well.
#[derive(Default)]
#[repr(align(64))]
struct Turn(Mutex<()>);

impl Default for Turns {
    fn default() -> Self {
        Self(std::array::from_fn(|_| Turn::default()))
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
        taken.map(|(_, turn)| turn.0.lock()).collect()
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
            let mut since = fill.since.lock();
            match (kind(op as u8), &*since) {
                (Kind::Read, _) | (_, Since::Overtaken) => {}
                // In the zone of the lease it comes after the LEASESET, and is
                // answered after it.
                (Kind::Home, _) if fill.at_home => {}
                (Kind::Home, _) => {
                    fill.undecided.send_modify(|n| *n += 1);
                    undecided.push(Undecided(fill.undecided.clone()));
                }
                _ if is_touch(op) => {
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
            *fill.since.lock() = Since::Overtaken;
        }
    }

    fn of(&self, key: &[u8]) -> impl Iterator<Item = &Fill> {
        // Nearly always there are none at all.
        let fills = (!self.keys.is_empty()).then(|| self.keys.get(key));
        fills.flatten().into_iter().flatten()
    }
}

impl Filling {
    fn read(&self) -> RwLockReadGuard<'_, Fills> {
        self.0.read()
    }

    /// Queue a LEASESET, which is what `post` does.
    fn begin<T>(&self, key: &[u8], at_home: bool, post: impl FnOnce() -> T) -> (u64, T) {
        let mut fills = self.0.write();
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
        let mut fills = self.0.write();
        let of_key = fills.keys.get_mut(key)?;
        if taken
            && let Some(fill) = of_key.iter().find(|fill| fill.n == n)
            && !matches!(*fill.since.lock(), Since::Overtaken)
            && *fill.undecided.borrow() > 0
        {
            return Some(fill.undecided.subscribe());
        }
        let mut since = Since::Overtaken;
        // One that was taken goes before all that were made earlier.
        of_key.retain(|fill| {
            if fill.n == n {
                since = std::mem::take(&mut *fill.since.lock());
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

/// What came of a request that is not sent again by whoever landed it.
type Landing = std::result::Result<Result<Answer>, Moved>;

/// A request on its way to a server.
struct Post {
    seat: Arc<Seat>,
    op: Op,
    started: Started,
    first: Option<Box<First>>,
}

/// What a server that is down is told ahead of a request.
struct First {
    /// The keys it missed changes of that the request may replace.
    keys: Vec<Box<[u8]>>,
    /// Whether it confirmed that they are deleted.
    told: JoinHandle<bool>,
}

impl Post {
    /// To one that is down only if nobody else can do it.
    fn new(inner: &Inner, seat: &Arc<Seat>, op: Op, body: Body) -> Self {
        let first = match seat.node.is_up() {
            true => None,
            false => inner.tell_first(seat, op, &body),
        };
        let started = seat.node.client.start(Some(seat.who), op, body);
        Self {
            seat: seat.clone(),
            op,
            started,
            first,
        }
    }

    /// See it through and tell the failure policy how it went. If it comes
    /// back since another server is at the address, the view says so by then.
    async fn land(self, inner: &Arc<Inner>, once: bool) -> Landing {
        let Self {
            seat,
            op,
            started,
            first,
        } = self;
        let client = &seat.node.client;
        match client.finish(started, Some(seat.who), op, once).await {
            Ok(result) => {
                if let Some(first) = first {
                    // Boxed, for others not to carry the room it takes.
                    Box::pin(inner.made_up_for(&seat, op, *first, &result)).await;
                }
                inner.note(&seat.node, &result);
                Ok(result)
            }
            Err(moved) => {
                if !seat.is_there() {
                    inner.settle().await;
                }
                Err(moved)
            }
        }
    }
}

/// The key that places a request.
fn key<'a>(op: Op, body: &'a [u8], via: &'a Via) -> &'a [u8] {
    match via {
        Via::Route(route) => route,
        Via::Key | Via::Lease(_) => wire::key_of(op as u8, body),
    }
}

/// What a server is being told that it missed.
struct Telling {
    seat: Arc<Seat>,
    /// How many keys were taken off the list.
    taken: usize,
    /// The request, unless there was no need for one, and the keys in it.
    sent: Option<(Post, Chunk)>,
}

impl Inner {
    /// Queue a request to the server of zone `at` that `key` is on, up or
    /// not; an error if the zone has none.
    fn post(&self, view: &View, at: usize, op: Op, body: Body, via: &Via) -> Result<Post> {
        match self.sends_to(view, at, key(op, &body, via)) {
            Some((_, seat)) => Ok(Post::new(self, seat, op, body)),
            None => Err(refused_all(&view.zones[at].name)),
        }
    }

    /// Queue a request of a caller that is gone once this is dropped, as by
    /// [`post`](Self::post), and what its answer is. Not `async` itself, as every
    /// step more is felt.
    fn ask<'a>(
        self: &'a Arc<Self>,
        view: &'a View,
        at: usize,
        op: Op,
        body: Body,
        via: &'a Via,
    ) -> impl Future<Output = Result<Answer>> + Send + 'a {
        let post = self.post(view, at, op, body, via);
        self.land(&view.zones[at].name, post, via, None, None)
    }

    /// The answer to a request posted to `zone`. One that was not sent, as its
    /// connection was lost or another server is at the address by now, is
    /// posted anew to whichever has the key, for as long as `caller` waits, if
    /// one is given. And which server answered or failed to, for those that ask
    /// `by` whom.
    async fn land(
        self: &Arc<Self>,
        zone: &str,
        post: Result<Post>,
        via: &Via,
        caller: Option<&Waits>,
        mut by: Option<&mut Option<Arc<Seat>>>,
    ) -> Result<Answer> {
        let mut post = post?;
        for _ in 0..MOVES {
            let op = post.op;
            if let Some(by) = &mut by {
                **by = Some(post.seat.clone());
            }
            let body = match post.land(self, true).await {
                Ok(result) => return result,
                Err(Moved(body)) => body,
            };
            if let Some(by) = &mut by {
                **by = None;
            }
            let view = self.view();
            let Some(at) = view.zone(zone) else {
                break;
            };
            let waits = caller.map(Waits::lock);
            if waits.as_ref().is_some_and(|waits| !**waits) {
                break;
            }
            post = self.post(&view, at, op, body, via)?;
        }
        Err(Error::Closed)
    }

    /// The same for a change, but once: what its server did not confirm is
    /// remembered.
    async fn land_change(
        self: &Arc<Self>,
        post: Post,
        body: &[u8],
        miss: Miss,
        ticket: &Arc<Ticket>,
    ) -> Landing {
        let (seat, op) = (post.seat.clone(), post.op);
        let landed = post.land(self, true).await;
        match &landed {
            Ok(Err(e)) if self.may_lack(e) => {
                self.missed(&seat, &changes_of(op, body), miss, ticket);
            }
            Ok(result) => self.refused_by(&seat, &untaken(op, body, result), miss, ticket),
            Err(_) => {}
        }
        landed
    }

    /// Whether a server that failed with `e` may lack what others have. The part of
    /// a batch that was too large to be sent to it is not so where a zone has more
    /// servers.
    fn may_lack(&self, e: &Error) -> bool {
        let is_unsent = matches!(e, Error::RequestTooLarge(_));
        is_missed(e) || is_unsent && self.with_view(|v| v.zones.len() > 1)
    }

    /// `seat` did not confirm `changes`. If the server is up, at whatever address
    /// by now, it is told at once, which `ticket` is held for.
    fn missed(
        self: &Arc<Self>,
        seat: &Seat,
        changes: &[Change<'_>],
        miss: Miss,
        ticket: &Arc<Ticket>,
    ) {
        let now = Instant::now();
        for &(key, ttl) in changes {
            // What came after it either got there or is on the list itself.
            if !self.changes.is_replaced(key, miss.since, seat.bit) {
                let until = until(now, ttl);
                let miss = Miss { until, ..miss };
                let here = |name: &str| self.with_view(|v| v.named(name).is_some());
                self.missed.add(&seat.name, key, miss, here);
            }
        }
        self.replay(&seat.name, false, ticket);
    }

    /// `seat` did not take new values for `keys`. Another zone may have, and then
    /// what it still has is old.
    fn refused_by(
        self: &Arc<Self>,
        seat: &Arc<Seat>,
        keys: &[&[u8]],
        miss: Miss,
        ticket: &Arc<Ticket>,
    ) {
        if keys.is_empty() || self.with_view(|v| v.zones.len() == 1) {
            return;
        }
        let _turns = self.turns.of(keys.iter().copied());
        for key in keys {
            if !self.changes.is_replaced(key, miss.since, seat.bit) {
                self.leave(seat, Op::Del, Body::copy(key), Some(miss), ticket);
            }
        }
    }

    /// The same for changes that were not sent and will not be: the server at the
    /// address may be another by now, and then the one that has the key now
    /// missed it as well.
    fn unsent(
        self: &Arc<Self>,
        seat: &Seat,
        changes: &[Change<'_>],
        miss: Miss,
        ticket: &Arc<Ticket>,
    ) {
        self.missed(seat, changes, miss, ticket);
        let view = self.view();
        let Some(at) = view.zone(&seat.zone) else {
            return;
        };
        for &change in changes {
            if let Some((_, now)) = self.sends_to(&view, at, change.0)
                && now.name != seat.name
            {
                self.missed(now, &[change], miss, ticket);
            }
        }
    }

    /// `seat` has a `change` that others of its zone would have been sent before
    /// it: they were down when it was made, and missed it.
    fn passed_by(
        self: &Arc<Self>,
        seat: &Arc<Seat>,
        change: Change<'_>,
        miss: Miss,
        ticket: &Arc<Ticket>,
    ) {
        let (view, key) = (self.view(), change.0);
        let _turn = self.turns.of(std::iter::once(key));
        let passed = self.passed(&view, seat, key);
        let is_newer = |s: &Arc<Seat>| self.changes.is_replaced(key, miss.since, s.bit);
        // With something newer for one of them, `seat` has what is old by now.
        if passed.iter().any(is_newer) {
            let del = Body::copy(key);
            self.leave(seat, Op::Del, del, Some(miss), ticket);
        }
        for passed in passed {
            self.missed(&passed, &[change], miss, ticket);
        }
    }

    /// Queue `op`, which nobody waits for, to `seat`, unless too much is there
    /// already; and what sees it through. If it changes something, what comes of
    /// that is remembered as `miss` says. If it is `awaited` after all, it is
    /// queued in any case, and whoever waits sends it again if it was not sent.
    fn behind(
        self: &Arc<Self>,
        seat: &Arc<Seat>,
        op: Op,
        body: Body,
        miss: Option<Miss>,
        awaited: bool,
        ticket: &Arc<Ticket>,
    ) -> Option<impl Future<Output = Landing> + Send + 'static> {
        let size = REQUEST_SIZE + body.len();
        let Some(held) = Behind::hold(ticket, seat, size, awaited) else {
            if let Some(miss) = miss {
                self.missed(seat, &changes_of(op, &body), miss, ticket);
            }
            return None;
        };
        let change = miss.map(|miss| (body.clone(), miss));
        let post = Post::new(self, seat, op, body);
        // Not the cluster itself, which may be dropped before this ends.
        let inner = Arc::downgrade(self);
        Some(async move {
            let Post {
                seat,
                op,
                started,
                first,
            } = post;
            let client = &seat.node.client;
            // Once: a later write of this caller may have overtaken it.
            let landed = client.finish(started, Some(seat.who), op, true).await;
            let Some(inner) = inner.upgrade() else {
                return landed;
            };
            match &landed {
                Ok(result) => {
                    if let Some(first) = first {
                        Box::pin(inner.made_up_for(&seat, op, *first, result)).await;
                    }
                    inner.note(&seat.node, result);
                }
                // It is up, only another one: no failure.
                Err(_) if !seat.is_there() => {
                    inner.settle().await;
                }
                Err(_) => inner.note::<()>(&seat.node, &Err(Error::Closed)),
            }
            if let Some((body, miss)) = change {
                let keys = || changes_of(op, &body);
                match &landed {
                    Ok(Err(e)) if inner.may_lack(e) => {
                        inner.missed(&seat, &keys(), miss, &held.ticket);
                    }
                    Ok(result) => {
                        let keys = untaken(op, &body, result);
                        inner.refused_by(&seat, &keys, miss, &held.ticket);
                    }
                    Err(_) if !awaited => inner.unsent(&seat, &keys(), miss, &held.ticket),
                    Err(_) => {}
                }
            }
            landed
        })
    }

    /// The same, with nobody to hear what comes of it.
    fn leave(
        self: &Arc<Self>,
        seat: &Arc<Seat>,
        op: Op,
        body: Body,
        miss: Option<Miss>,
        ticket: &Arc<Ticket>,
    ) {
        if let Some(landing) = self.behind(seat, op, body, miss, false, ticket) {
            tokio::spawn(landing);
        }
    }

    /// Delete `keys` in every zone but the one at `except`, in their turn, which
    /// the caller has. There they were changed `by` that server, if it is known
    /// to have; what the others of that zone missed they still have to be told. If
    /// it is their `copies` that are to go, the home zone keeps what it has.
    fn del_elsewhere<'a>(
        self: &Arc<Self>,
        view: &View,
        except: usize,
        keys: impl Iterator<Item = (&'a [u8], Option<&'a Seat>)> + Clone,
        copies: bool,
        ticket: &Arc<Ticket>,
    ) {
        let mut since = self.changes.now();
        for (key, by) in keys.clone() {
            since = self.changes.changed(key, true, by.map_or(0, |by| by.bit));
        }
        let zones = (0..view.zones.len()).filter(|&at| at != except && !(copies && at == HOME));
        for zone in zones {
            let mut parcels = Parcels::default();
            for (key, _) in keys.clone() {
                let item = (0, Op::Del as u8, key);
                if let Some(to) = parcels.change(self, view, zone, item, false, false) {
                    self.changes.told(key, since, to.seat.bit);
                }
            }
            self.leave_parcels(parcels, Miss::new(copies, since), ticket);
        }
    }

    /// Send parcels of changes that nobody waits for, and remember what of them
    /// goes to no server.
    fn leave_parcels(self: &Arc<Self>, parcels: Parcels, miss: Miss, ticket: &Arc<Ticket>) {
        for (seat, key, ttl) in parcels.skipped {
            self.missed(&seat, &[(&key, ttl)], miss, ticket);
        }
        for parcel in parcels.by.into_values() {
            let body = parcel.enc.finish().into();
            self.leave(&parcel.seat, Op::Batch, body, Some(miss), ticket);
        }
    }

    /// Tell the server called `name` what it has missed, if there is anything and
    /// it is up, wherever that is by now, in a task of its own. It is over once the
    /// server is down again, or has been told all; the tickets are held until it was
    /// tried. Unless the server has `answered` just now, it has to answer a ping
    /// first: until it does, the other zones are to keep what they have.
    pub(crate) fn replay(self: &Arc<Self>, name: &str, answered: bool, ticket: &Arc<Ticket>) {
        let is_up = self.with_view(|v| v.named(name).is_some_and(|seat| seat.node.is_up()));
        if !is_up || !self.missed.begin(name, ticket) {
            return;
        }
        let (inner, name) = (Arc::downgrade(self), Box::<str>::from(name));
        let mut answers = answered;
        tokio::spawn(async move {
            let mut tickets = Vec::new();
            loop {
                let Some(inner) = inner.upgrade() else { return };
                tickets.append(&mut inner.missed.tickets(&name));
                let up = || {
                    let seat = inner.with_view(|v| v.named(&name).cloned());
                    seat.filter(|seat| seat.node.is_up())
                };
                let Some(seat) = up() else {
                    inner.missed.end(&name);
                    // Back at that very moment, it found this task still there.
                    if up().is_some() {
                        inner.replay(&name, true, &Ticket::new(&inner));
                    }
                    return;
                };
                let ticket = tickets.first().cloned();
                let ticket = ticket.unwrap_or_else(|| Ticket::new(&inner));
                answers = answers || inner.is_back(&seat).await;
                if answers {
                    let Some(telling) = inner.tell(&seat, true, &ticket) else {
                        return;
                    };
                    answers = inner.told(telling, true).await;
                }
                if answers {
                    continue;
                }
                drop((inner, seat));
                tickets.clear();
                drop(ticket);
                tokio::time::sleep(REPLAY_GAP).await;
            }
        });
    }

    /// Whether `seat` answers a ping as the server it is.
    async fn is_back(self: &Arc<Self>, seat: &Seat) -> bool {
        let client = &seat.node.client;
        let answer = client.ping().await;
        self.note(&seat.node, &answer);
        if client.who().is_some_and(|who| who.number != seat.who) {
            self.settle().await;
            return false;
        }
        answer.is_ok()
    }

    /// Tell `seat`, which has answered a ping, what it has missed so far, and
    /// then have it used; whether that worked. What it misses meanwhile it is told
    /// last, all of it but without waiting: with a client that writes all the time
    /// there is always more.
    pub(crate) async fn catch_up(self: &Arc<Self>, seat: &Arc<Seat>) -> bool {
        let ticket = Ticket::new(self);
        let mut left = self.missed.len(&seat.name);
        while left > 0
            && let Some(telling) = self.tell(seat, false, &ticket)
        {
            left = left.saturating_sub(telling.taken);
            if !self.told(telling, false).await {
                // Used all the same, if it has answered something else meanwhile.
                self.replay(&seat.name, false, &ticket);
                return false;
            }
        }
        self.answered(&seat.node);
        true
    }

    /// `seat` has answered and is about to be used: tell it everything it has
    /// missed by now, ahead of what it is asked then. What it does not confirm it is
    /// told again.
    pub(crate) fn tell_all(self: &Arc<Self>, seat: &Arc<Seat>) {
        let mut left = self.missed.len(&seat.name);
        if left == 0 {
            return;
        }
        let ticket = Ticket::new(self);
        while left > 0
            && let Some(telling) = self.tell(seat, false, &ticket)
        {
            left = left.saturating_sub(telling.taken);
            let (inner, seat, ticket) = (self.clone(), seat.clone(), ticket.clone());
            tokio::spawn(async move {
                if !inner.told(telling, true).await {
                    inner.replay(&seat.name, false, &ticket);
                }
            });
        }
    }

    /// `op` is about to be queued to `seat`, which is down, as nobody else can do
    /// it. If the server missed changes of the keys in it, they are deleted there
    /// first, or it would go by an old value if it is back. What it may replace of
    /// them is for [`made_up_for`](Self::made_up_for).
    fn tell_first(&self, seat: &Seat, op: Op, body: &[u8]) -> Option<Box<First>> {
        let items: Vec<_> = match op {
            Op::Batch => wire::frames(body).into_iter().flatten().collect(),
            _ => vec![(op as u8, body)],
        };
        let (mut dels, mut keys) = (wire::BatchEncoder::default(), Vec::new());
        for (item, body) in items {
            let key = wire::key_of(item, body);
            if !self.missed.has(&seat.name, key) {
                continue;
            }
            dels.del(key);
            let is_touch = Op::from_u8(item).is_none_or(is_touch);
            if !is_touch && !matches!(kind(item), Kind::Read) {
                keys.push(key.into());
            }
        }
        if dels.is_empty() {
            return None;
        }
        let (client, who) = (seat.node.client.clone(), Some(seat.who));
        let dels = client.start(who, Op::Batch, dels.finish().into());
        let told = tokio::spawn(async move {
            let landed = client.finish(dels, who, Op::Batch, true).await;
            matches!(landed, Ok(Ok(_)))
        });
        Some(Box::new(First { keys, told }))
    }

    /// `seat` has answered `op`: what it missed of the keys it was told `first` it
    /// need not be told any more, unless `op` has left all as it was and that was
    /// lost. But whoever stood in for it is, of what was there before.
    async fn made_up_for(
        self: &Arc<Self>,
        seat: &Arc<Seat>,
        op: Op,
        First { keys, told }: First,
        result: &Result<Answer>,
    ) {
        let Ok((status, _)) = result else { return };
        let is_home = matches!(kind(op as u8), Kind::Home);
        if is_home && *status != Status::Ok && !told.await.unwrap_or(false) {
            return;
        }
        let forget = |key: Box<[u8]>| Some((self.missed.forget(&seat.name, &key)?, key));
        let missed: Vec<_> = keys.into_iter().filter_map(forget).collect();
        let (view, ticket) = (self.view(), Ticket::new(self));
        if view.zones.first().is_some_and(|z| z.name == seat.zone) {
            let _turns = self.turns.of(missed.iter().map(|(_, key)| &**key));
            for (miss, key) in &missed {
                let keys = std::iter::once((&**key, miss.since));
                self.stood_in(&view, seat, keys, miss.since, &ticket);
            }
        }
    }

    /// Delete what another server of the home zone had of `keys`, each with when
    /// it was missed, while it stood in for `seat`, up to the change `until`.
    fn stood_in<'a>(
        self: &Arc<Self>,
        view: &View,
        seat: &Seat,
        keys: impl Iterator<Item = (&'a [u8], Stamp)>,
        until: Stamp,
        ticket: &Arc<Ticket>,
    ) {
        let mut parcels = Parcels::default();
        for (key, since) in keys {
            let mut skipped = Vec::new();
            // One that missed it as well did not have it, and is told that itself.
            let has = |other: &Seat| !self.missed.has(&other.name, key);
            let other = self.stand_in(view, seat, key, has, &mut skipped);
            let skipped = skipped.into_iter().map(|seat| (seat, key.into(), 0));
            parcels.skipped.extend(skipped);
            // But if that is the key's own, what it was given since is to stay.
            let is_kept = |other: &Arc<Seat>| {
                let own = self.owner(&view.zones[HOME], key);
                own.is_some_and(|(_, own)| Arc::ptr_eq(own, other))
                    && self.changes.is_replaced(key, since, other.bit)
            };
            if let Some((at, other)) = other.filter(|(_, other)| !is_kept(other)) {
                parcels.put((HOME, at), other, (0, Op::Del as u8, key), false);
            }
        }
        self.leave_parcels(parcels, Miss::new(false, until), ticket);
    }

    /// Delete some of the keys `seat` has missed changes of; `None` if there are
    /// none. It may still have the old value, and another zone may have copied
    /// that, so they are deleted in every zone, all at once; the next read fills
    /// them again. Except where the value that was set has run out by now: the
    /// other zones have nothing to delete then. What `seat` answers is for
    /// [`told`](Self::told).
    ///
    /// It is the task of [`replay`](Self::replay) that asks, or else the server is
    /// not used yet.
    fn tell(
        self: &Arc<Self>,
        seat: &Arc<Seat>,
        task: bool,
        ticket: &Arc<Ticket>,
    ) -> Option<Telling> {
        let mut keys = self.missed.take(&seat.name, task)?;
        let mut telling = Telling {
            seat: seat.clone(),
            taken: keys.len(),
            sent: None,
        };
        let view = self.view();
        let _turns = self.turns.of(keys.iter().map(|(key, _)| &**key));
        let zone = view.zone(&seat.zone);
        if zone == Some(HOME) {
            // By now its changes are not copies.
            keys.retain(|(_, miss)| !miss.copy);
            let missed = keys.iter().map(|(key, miss)| (&**key, miss.since));
            self.stood_in(&view, seat, missed, self.changes.now(), ticket);
        }
        keys.retain(|(key, miss)| !self.changes.is_replaced(key, miss.since, seat.bit));
        if keys.is_empty() {
            return Some(telling);
        }
        let mut dels = wire::BatchEncoder::default();
        keys.iter().for_each(|(key, _)| dels.del(key));
        let post = Post::new(self, seat, Op::Batch, dels.finish().into());
        let now = Instant::now();
        for copies in [false, true] {
            let is_there = |miss: &Miss| miss.until.is_none_or(|until| until > now);
            let keys = keys.iter();
            let keys = keys.filter(|(_, miss)| miss.copy == copies && is_there(miss));
            let keys = keys.map(|(key, _)| (&**key, Some(&**seat)));
            let except = zone.unwrap_or(usize::MAX);
            self.del_elsewhere(&view, except, keys, copies, ticket);
        }
        // Should this not get there, it is to be done again.
        let since = self.changes.now();
        keys.iter_mut().for_each(|(_, miss)| miss.since = since);
        telling.sent = Some((post, keys));
        Some(telling)
    }

    /// Whether the server confirmed what it was told. If not, it goes back on the
    /// list. One that is not `used` yet is not put back into use by its answer.
    async fn told(self: &Arc<Self>, telling: Telling, used: bool) -> bool {
        let Telling { seat, sent, .. } = telling;
        let Some((post, keys)) = sent else {
            return true;
        };
        let landed = if used {
            post.land(self, true).await
        } else {
            let client = &seat.node.client;
            client
                .finish(post.started, Some(seat.who), Op::Batch, true)
                .await
        };
        let confirmed = matches!(landed, Ok(Ok(_)));
        if !confirmed {
            let here = |name: &str| self.with_view(|v| v.named(name).is_some());
            self.missed.put_back(&seat.name, keys, here);
        }
        confirmed
    }

    async fn answer(self: &Arc<Self>, op: Op, body: Body, via: Via) -> Result<Answer> {
        let view = self.view();
        if view.zones.is_empty() {
            return Err(nobody());
        }
        match op {
            Op::Get | Op::Ttl | Op::LeaseGet => self.read(&view, op, body, &via).await,
            Op::LeaseSet => self.lease_set(view, body, via).await,
            _ if is_change(op as u8) => {
                let waits = Arc::<Waits>::default();
                let change = self.clone().change(op, body, waits.clone());
                Through::new(change, waits).await
            }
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
        let copies = op != Op::Take && view.zones.len() > 1;
        if !copies && undecided.is_empty() {
            let zone = &view.zones[HOME].name;
            return self.land(zone, post, &via, None, None).await;
        };
        // On its own: a caller that stops waiting must not leave the copies.
        let (inner, ticket, caller) = (self.clone(), Ticket::new(self), Caller::default());
        let waits = caller.0.clone();
        let all = tokio::spawn(async move {
            let zone = &view.zones[HOME].name;
            let mut by = None;
            let landing = inner.land(zone, post, &via, Some(&waits), Some(&mut by));
            let result = landing.await;
            let changed = match &result {
                Ok((status, _)) => *status == Status::Ok,
                Err(e) => is_lost(e),
            };
            if changed {
                // Behind every write that is ahead of the change at home.
                let _turn = inner.turns.of(std::iter::once(&*del));
                inner.filling.read().changed(&del);
                let by = by.as_deref().filter(|_| result.is_ok());
                let keys = std::iter::once((&*del, by));
                inner.del_elsewhere(&view, HOME, keys, true, &ticket);
            }
            drop(undecided);
            result
        });
        joined(all.await)?
    }

    async fn read(self: &Arc<Self>, view: &View, op: Op, body: Body, via: &Via) -> Result<Answer> {
        let key = Body::copy(key(op, &body, via));
        let (first, second) = self.reads(view, self.own(view), &key);
        let mut from = first;
        let mut answer = self.ask(view, first, op, body.clone(), via).await;
        if let Some(second) = second {
            match &answer {
                Err(e) if down(e) => {
                    let other = self.ask(view, second, op, body, via).await;
                    // One that failed as well says nothing more than the first.
                    if other.is_ok() {
                        (from, answer) = (second, other);
                    }
                }
                Ok((status, body)) => {
                    let found = self.elsewhere(view, (first, second), op, &key, *status, body);
                    if let Some(found) = found.await {
                        return Ok((Status::Ok, found));
                    }
                }
                Err(_) => {}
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

    /// What the `second` zone knows of `key` that the `first` did not when it
    /// answered `op` with this `status` and `body`, if it is asked at all. A
    /// value is copied into the first.
    async fn elsewhere(
        self: &Arc<Self>,
        view: &View,
        (first, second): (usize, usize),
        op: Op,
        key: &Body,
        status: Status,
        body: &[u8],
    ) -> Option<Bytes> {
        match (op, status) {
            (Op::Ttl, _) if is_brief(status as u8, body) => {
                let other = self.ask(view, second, Op::Ttl, key.clone(), &Via::Key);
                let (other, ttl) = other.await.ok()?;
                (left(other as u8, &ttl) > left(status as u8, body)).then_some(ttl)
            }
            (Op::Get | Op::LeaseGet, Status::NotFound) => {
                let since = self.changes.now();
                let (value, until) = self.find(view, second, key).await?;
                self.copy(view, first, key, &value, until, since);
                Some(value)
            }
            (Op::LeaseGet, Status::Lease) => {
                let token = wire::lease_token(body).ok()?;
                // If it is still there, this is the caller that is to refresh it.
                let there = self.ask(view, first, Op::Ttl, key.clone(), &Via::Key);
                let (found, there) = tokio::join!(self.find(view, second, key), there);
                let (value, until) =
                    found.filter(|_| there.is_ok_and(|(status, _)| status == Status::NotFound))?;
                // A counter would go with the copy, so it is for the caller to
                // store what the home zone has lost.
                if first == HOME && is_integer(&value) {
                    return None;
                }
                // Not in anyone's way: a write or delete since has ended the lease.
                let copy = wire::encode_lease_set(key, &value, token, copy_ttl(until), 0);
                let (_, seat) = self.owner(&view.zones[first], key)?;
                let ticket = Ticket::new(self);
                self.leave(seat, Op::LeaseSet, copy.into(), None, &ticket);
                Some(value)
            }
            _ => None,
        }
    }

    /// The value zone `at` has under `key`, and until when that is there; `None`
    /// for good.
    async fn find(
        self: &Arc<Self>,
        view: &View,
        at: usize,
        key: &Body,
    ) -> Option<(Bytes, Option<Instant>)> {
        let asked = Instant::now();
        // In this order: what is left when the value is read is no more.
        let ttl = self.ask(view, at, Op::Ttl, key.clone(), &Via::Key);
        let get = self.ask(view, at, Op::Get, key.clone(), &Via::Key);
        match tokio::join!(ttl, get) {
            (Ok((Status::Ok, ttl)), Ok((Status::Ok, value))) => {
                Some((value, until(asked, wire::ttl_ms(&ttl).ok()?)))
            }
            // Stored in between, or a server that would not say.
            (_, Ok((Status::Ok, value))) => Some((value, Some(asked))),
            _ => None,
        }
    }

    /// Store in zone `at` what a read that missed there at `since` found in
    /// another, unless this client has changed the key since, or the zone has it
    /// by now. It may outlive a delete that another client makes at the same
    /// time, but not for longer than [`COPY_TTL`], or than the original.
    fn copy(
        self: &Arc<Self>,
        view: &View,
        at: usize,
        key: &Body,
        value: &[u8],
        until: Option<Instant>,
        since: Stamp,
    ) {
        if is_integer(value) {
            return;
        }
        let Some((_, seat)) = self.owner(&view.zones[at], key) else {
            return;
        };
        let add = wire::encode_set_xf(key, value, copy_ttl(until), 0);
        let _turn = self.turns.of(std::iter::once(&**key));
        let ticket = Ticket::new(self);
        if seat.node.is_up() && self.changes.is_same(key, since) {
            self.leave(seat, Op::Add, add.into(), None, &ticket);
        }
    }

    /// A SET, DEL, EXPIRE or PERSIST: to every zone, for as long as `waits` says
    /// that somebody waits for it. To be seen through in any case, so that what a
    /// server misses is remembered.
    async fn change(self: Arc<Self>, op: Op, body: Body, waits: Arc<Waits>) -> Result<Answer> {
        if body.len() > MAX_FRAME {
            // It goes to no zone, and none is to be thought to have missed it.
            return Err(Error::RequestTooLarge(body.len()));
        }
        let key = Body::copy(wire::key_of(op as u8, &body));
        let is_del = op == Op::Del;
        let ticket = Ticket::new(&self);
        let mut since = self.changes.now();
        let mut deleted = (Status::NotFound, Bytes::new());
        // The servers it was not sent to at first. The zones of a delete's have to
        // confirm it even if they are down by now.
        let mut owing: Vec<Arc<Seat>> = Vec::new();
        for _ in 0..MOVES {
            let view = self.view();
            if view.zones.is_empty() {
                // It was not when this began: DNS names others by now.
                return Err(nobody());
            }
            let (first, second) = self.reads(&view, self.own(&view), &key);
            let must = |at: usize| {
                let owes = |seat: &Arc<Seat>| seat.zone == view.zones[at].name;
                at == first || is_del && owing.iter().any(owes)
            };
            let (post, mut sent) = {
                let waits = waits.lock();
                if !*waits {
                    break;
                }
                let _turn = self.turns.of(std::iter::once(&*key));
                self.filling.read().asked(op, &key, &body);
                since = self.changes.changed(&key, !is_touch(op), 0);
                let miss = Miss::new(false, since);
                self.send_all(&view, (first, must), (op, &body), miss, &ticket)?
            };
            let gone = |seat: &Arc<Seat>| view.zones.iter().all(|z| z.name != seat.zone);
            if is_del && owing.iter().any(gone) {
                return Err(Error::Closed);
            }
            owing.clear();
            let (seat, miss) = (post.seat.clone(), Miss::new(false, since));
            let landed = self.land_change(post, &body, miss, &ticket).await;
            sent.landed(first, seat, landed);
            let failed = sent.failed.is_some();
            // The own zone does not have what a read would find in the other: a
            // counter, say, which only the home zone keeps.
            let missing = matches!(sent.of(first), Some((Status::NotFound, _)));
            let asks = second.filter(|_| (is_touch(op) || is_del) && missing);
            // A delete waits for every one, as the one that fails may not be the
            // last to delete it.
            while match self.confirm {
                _ if !is_del && (failed || !sent.owing.is_empty()) => false,
                _ if asks.is_some_and(|at| sent.waiting.contains(&at)) => true,
                Some(Confirm::Zones(n)) => sent.confirmed().count() < n,
                Some(Confirm::All) => true,
                None => is_del,
            } && sent.next().await
            {}
            let answers = sent.answers.iter().map(|(_, answer)| answer);
            if let Some(found) = { answers }.find(|(status, _)| *status != Status::NotFound) {
                deleted = found.clone();
            }
            if !sent.owing.is_empty() {
                // Not sent, and a later write may be there by now: to be last in
                // every zone or in none, it goes to all of them again.
                owing = std::mem::take(&mut sent.owing);
                self.follow(sent, op, &body, miss, &ticket);
                continue;
            }
            let confirmed = self.confirmed(&view, |at| sent.confirmed().any(|c| c == at));
            let error = sent.failed.take();
            let first = asks.and_then(|at| sent.of(at)).or_else(|| sent.of(first));
            let answer = if is_del {
                Some(deleted)
            } else {
                first.cloned()
            };
            self.follow(sent, op, &body, miss, &ticket);
            return match (error, answer) {
                (Some(e), _) if failed || is_del && self.confirm.is_none() => Err(e),
                (_, Some(answer)) => confirmed.map(|()| answer),
                _ => Err(Error::Closed),
            };
        }
        // Whoever has the key there now missed it, and will not be sent it.
        let miss = Miss::new(false, since);
        for seat in owing {
            self.unsent(&seat, &[change_of(op as u8, &body)], miss, &ticket);
        }
        Err(Error::Closed)
    }

    /// Queue a change to every zone, and note what those that are down miss: the
    /// request to the `first`, and what comes of the others. Where it `must` go,
    /// it does so even if nobody seems to be there.
    fn send_all(
        self: &Arc<Self>,
        view: &View,
        (first, must): (usize, impl Fn(usize) -> bool),
        (op, body): (Op, &Body),
        miss: Miss,
        ticket: &Arc<Ticket>,
    ) -> Result<(Post, Sent)> {
        let awaited = op == Op::Del || self.confirm.is_some();
        let mut sent = Sent {
            is_awaited: awaited,
            ..Sent::default()
        };
        let mut post = None;
        for at in 0..view.zones.len() {
            let place = self.place_change(view, at, must(at), (op, body), miss, ticket);
            if place.as_ref().is_some_and(|place| !place.is_own) {
                sent.stands_in = Some(at);
            }
            match place.map(|place| place.seat) {
                Some(seat) if at == first => post = Some(Post::new(self, seat, op, body.clone())),
                None if at == first => return Err(refused_all(&view.zones[at].name)),
                Some(seat) => {
                    if let Some(landing) =
                        self.behind(seat, op, body.clone(), Some(miss), awaited, ticket)
                    {
                        let seat = seat.clone();
                        sent.waiting.push(at);
                        sent.tasks.spawn(async move { (at, seat, landing.await) });
                    }
                }
                None => {}
            }
        }
        let post = post.ok_or(Error::Closed)?;
        Ok((post, sent))
    }

    /// Where a change of one key goes in zone `at`, as [`place`](Self::place)
    /// says, which the caller is to send it to; and note which servers miss it.
    fn place_change<'a>(
        self: &Arc<Self>,
        view: &'a View,
        at: usize,
        must: bool,
        (op, body): (Op, &[u8]),
        miss: Miss,
        ticket: &Arc<Ticket>,
    ) -> Option<Place<'a>> {
        let key = wire::key_of(op as u8, body);
        let mut skipped = Vec::new();
        let place = self.place(view, at, key, must, &mut skipped);
        for seat in skipped {
            self.missed(&seat, &[change_of(op as u8, body)], miss, ticket);
        }
        if let Some(place) = &place {
            self.changes.told(key, miss.since, place.seat.bit);
        }
        place
    }

    /// See to what nobody waits for any more. One that turns out not to have been
    /// sent is not sent again.
    fn follow(
        self: &Arc<Self>,
        mut sent: Sent,
        op: Op,
        body: &Body,
        miss: Miss,
        ticket: &Arc<Ticket>,
    ) {
        // If it was not to be waited for, that is taken care of.
        if sent.waiting.is_empty() || !sent.is_awaited {
            return sent.tasks.detach_all();
        }
        let (inner, body, ticket) = (Arc::downgrade(self), body.clone(), ticket.clone());
        tokio::spawn(async move {
            while sent.next().await {}
            if let Some(inner) = inner.upgrade() {
                for seat in sent.owing {
                    inner.unsent(&seat, &[change_of(op as u8, &body)], miss, &ticket);
                }
            }
        });
    }

    /// Have `seat` of the only zone do a change, or a batch of which it has
    /// everything. If it was not sent there, `again` sees to it, for as long as
    /// somebody waits.
    async fn change_at<T>(
        self: Arc<Self>,
        seat: Arc<Seat>,
        (op, body): (Op, Body),
        waits: Arc<Waits>,
        read: impl FnOnce(Answer) -> Result<T>,
        again: impl FnOnce(Arc<Self>, Body, Arc<Waits>) -> Pending<'static, T>,
    ) -> Result<T> {
        if op != Op::Batch {
            let key = wire::key_of(op as u8, &body);
            self.changes.changed(key, !is_touch(op), seat.bit);
        }
        let since = self.changes.now();
        let miss = Miss::new(false, since);
        let landed = Post::new(&self, &seat, op, body.clone())
            .land(&self, true)
            .await;
        let missed = match landed {
            Ok(Err(e)) if is_missed(&e) => {
                let ticket = Ticket::new(&self);
                self.missed(&seat, &changes_of(op, &body), miss, &ticket);
                return Err(e);
            }
            Ok(result) => return result.and_then(read),
            Err(Moved(_)) => {
                let waiting = *waits.lock();
                match waiting {
                    true => again(self.clone(), body.clone(), waits.clone()).await,
                    false => Err(Error::Closed),
                }
            }
        };
        if missed.is_err() && !*waits.lock() {
            self.unsent(&seat, &changes_of(op, &body), miss, &Ticket::new(&self));
        }
        missed
    }

    /// Whether as many zones confirmed a change as are to, or which did not.
    fn confirmed(&self, view: &View, confirmed: impl Fn(usize) -> bool) -> Result<()> {
        let Some(confirm) = self.confirm else {
            return Ok(());
        };
        let zones = (0..view.zones.len()).filter(|&at| !confirmed(at));
        let mut missing: Vec<_> = zones.map(|at| view.zones[at].name.to_string()).collect();
        let have = view.zones.len() - missing.len();
        missing.extend(view.unknown().map(ToString::to_string));
        match confirm {
            Confirm::Zones(n) if have >= n => Ok(()),
            Confirm::All if missing.is_empty() => Ok(()),
            _ => Err(Error::Unconfirmed(missing)),
        }
    }

    async fn lease_set(self: &Arc<Self>, view: Arc<View>, body: Body, via: Via) -> Result<Answer> {
        let Via::Lease(hash) = via else {
            unreachable!("a lease is stored by its token");
        };
        let given = |z: &crate::cluster::Zone| zone_hash(&z.name) == hash;
        let key = Body::copy(wire::key_of(Op::LeaseSet as u8, &body));
        let at = match view.zones.iter().position(given) {
            Some(at) => at,
            // A token that was not a client's.
            None if hash == 0 => self.reads(&view, self.own(&view), &key).0,
            // The zone is gone, and its leases with it.
            None => return Ok((Status::NotFound, Bytes::new())),
        };
        let owner = self.sends_to(&view, at, &key);
        if at != HOME && owner.is_some_and(|(_, seat)| !seat.node.is_up()) {
            // So is its server, and nobody is to wait for that.
            return Ok((Status::NotFound, Bytes::new()));
        }
        // Without the lease, and with the value as it is.
        let l = wire::lease_set_body(&body)?;
        let (op, plain) = plain_set(l.key, l.value, l.ttl_ms, l.early_ms);
        let ttl = l.ttl_ms;
        let post = || {
            // It may be refused, and then it replaces nothing.
            let since = self.changes.changed(&key, false, 0);
            let post = self.post(&view, at, Op::LeaseSet, body.clone(), &via);
            (post, since)
        };
        let (fill, (post, since)) = self.filling.begin(l.key, at == HOME, post);
        // On its own, as above.
        let (inner, ticket, caller) = (self.clone(), Ticket::new(self), Caller::default());
        let waits = caller.0.clone();
        let all = tokio::spawn(async move {
            let zone = &view.zones[at];
            let mut by = None;
            let landing = inner.land(&zone.name, post, &via, Some(&waits), Some(&mut by));
            let result = landing.await;
            let taken = matches!(result, Ok((Status::Ok, _)));
            let miss = Miss::new(false, since);
            match (&result, &by) {
                // It may have been stored there, and only there.
                (Err(e), Some(seat)) if is_missed(e) => {
                    inner.missed(seat, &[(&key, ttl)], miss, &ticket);
                }
                // The key's own server may be back by now.
                (_, Some(seat)) if taken => inner.passed_by(seat, (&key, ttl), miss, &ticket),
                _ => {}
            }
            let mut sent = Sent {
                is_awaited: inner.confirm.is_some(),
                ..Sent::default()
            };
            let mut overtaken = true;
            let mut write = |after: Option<(Op, Body)>| {
                overtaken = false;
                let by = by.as_ref().map_or(0, |by| by.bit);
                let since = inner.changes.changed(&key, true, by);
                for at in (0..view.zones.len()).filter(|&other| other != at) {
                    let miss = Miss::new(false, since);
                    let place = inner.place_change(&view, at, false, (op, &plain), miss, &ticket);
                    let Some(place) = place else { continue };
                    if !place.is_own {
                        sent.stands_in = Some(at);
                    }
                    let seat = place.seat.clone();
                    let plain = inner.behind(&seat, op, plain.clone(), Some(miss), false, &ticket);
                    if let Some((op, body)) = &after {
                        inner.leave(&seat, *op, body.clone(), Some(miss), &ticket);
                    }
                    if let Some(plain) = plain {
                        sent.tasks.spawn(async move { (at, seat, plain.await) });
                    }
                }
            };
            while let Some(mut undecided) = inner.filling.end(&key, fill, taken, &mut write) {
                let _ = undecided.wait_for(|&n| n == 0).await;
            }
            if !taken || overtaken || inner.confirm.is_none() {
                // What came after it has the zones' answers to itself.
                sent.tasks.detach_all();
                return result;
            }
            while sent.next().await {}
            let confirmed = |zone| {
                let is_own = || {
                    let owner = inner.owner(&view.zones[at], &key);
                    owner.is_some_and(|(_, seat)| seat.node.is_up())
                };
                zone == at && is_own() || sent.confirmed().any(|c| c == zone)
            };
            inner.confirmed(&view, confirmed)?;
            result
        });
        joined(all.await)?
    }
}

/// What came of a change in the zones it was sent to.
#[derive(Default)]
struct Sent {
    tasks: JoinSet<(usize, Arc<Seat>, Landing)>,
    /// The zones that have not answered yet.
    waiting: Vec<usize>,
    /// Whether what comes of it in the others than the first is waited for.
    is_awaited: bool,
    answers: Vec<(usize, Answer)>,
    /// The zone where another than the key's own server got it.
    stands_in: Option<usize>,
    /// Those it was not sent to after all.
    owing: Vec<Arc<Seat>>,
    /// What the first that failed failed with.
    failed: Option<Error>,
}

impl Sent {
    fn landed(&mut self, at: usize, seat: Arc<Seat>, landing: Landing) {
        match landing {
            Ok(Ok(answer)) => self.answers.push((at, answer)),
            Ok(Err(e)) => _ = self.failed.get_or_insert(e),
            Err(Moved(_)) => self.owing.push(seat),
        }
    }

    /// Wait for another zone; `false` if none is left.
    async fn next(&mut self) -> bool {
        let Some(landed) = self.tasks.join_next().await else {
            return false;
        };
        match joined(landed) {
            Ok((at, seat, landing)) => {
                self.waiting.retain(|&waiting| waiting != at);
                self.landed(at, seat, landing);
            }
            Err(e) => _ = self.failed.get_or_insert(e),
        }
        true
    }

    fn of(&self, at: usize) -> Option<&Answer> {
        let answer = self.answers.iter().find(|(zone, _)| *zone == at);
        answer.map(|(_, answer)| answer)
    }

    /// The zones where the key's own server has it.
    fn confirmed(&self) -> impl Iterator<Item = usize> {
        let zones = self.answers.iter().map(|(at, _)| *at);
        zones.filter(|&at| self.stands_in != Some(at))
    }
}

/// A future that is seen through in a task of its own if whoever awaits it stops
/// doing so. `waits` is told, so that nothing more is sent than has to be.
struct Through<F: Future<Output: Send + 'static> + Send + 'static> {
    work: Option<Pin<Box<F>>>,
    begun: bool,
    waits: Arc<Waits>,
}

impl<F: Future<Output: Send + 'static> + Send + 'static> Through<F> {
    fn new(work: F, waits: Arc<Waits>) -> Self {
        Self {
            work: Some(Box::pin(work)),
            begun: false,
            waits,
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
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            *self.waits.lock() = false;
            runtime.spawn(work);
        }
    }
}

/// The zone whose name sorts first.
pub(crate) const HOME: usize = 0;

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
pub(crate) struct Ticket(u64, watch::Sender<Tickets>);

impl Ticket {
    pub(crate) fn new(inner: &Inner) -> Arc<Self> {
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
    /// `None` if the server has too much queued already, unless it is to have it
    /// `all`.
    fn hold(ticket: &Arc<Ticket>, seat: &Arc<Seat>, size: usize, all: bool) -> Option<Self> {
        let queued = &seat.node.behind;
        let before = queued.fetch_add(size, Relaxed);
        // One that is larger than the limit goes when nothing else is there.
        if !all && before > 0 && before + size > BEHIND_MAX {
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
            Some(seat) if is_change(op as u8) => Box::pin(self.call_change(seat, op, body, decode)),
            Some(seat) => Box::pin(self.call(seat, op, body, via, decode)),
            None => Box::pin(self.across(op, body, via, decode)),
        }
    }

    /// The server a request goes to in a cluster of one zone, where that is
    /// all there is to it. A lease has to know its zone even so, and a change
    /// that others have to confirm, or that the key's own server misses, takes
    /// more.
    fn only(&self, key: &[u8], op: Op) -> Option<Arc<Seat>> {
        let inner = &self.inner;
        inner.with_view(|view| match &*view.zones {
            [_] if is_change(op as u8) => inner.only(view, key).cloned(),
            [zone] if !matches!(op, Op::LeaseGet | Op::LeaseSet) => {
                inner.seat(zone, key).map(|(_, seat)| seat.clone())
            }
            _ => None,
        })
    }

    /// A change of a key that is on one server.
    async fn call_change<T>(
        &self,
        seat: Arc<Seat>,
        op: Op,
        body: Body,
        decode: Decode<T>,
    ) -> Result<T> {
        let (inner, waits) = (self.inner.clone(), Arc::<Waits>::default());
        let work = inner.change_at(
            seat,
            (op, body),
            waits.clone(),
            Ok,
            move |inner, body, waits| Box::pin(inner.change(op, body, waits)),
        );
        let (status, body) = Through::new(work, waits).await?;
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
        let post = Post::new(&self.inner, &seat, op, body);
        match post.land(&self.inner, false).await {
            Ok(result) => result.and_then(|(status, body)| decode(status, body)),
            Err(Moved(body)) => Box::pin(self.across(op, body, via, decode)).await,
        }
    }

    async fn across<T>(&self, op: Op, body: Body, via: Via, decode: Decode<T>) -> Result<T> {
        let (status, body) = self.inner.answer(op, body, via).await?;
        decode(status, body)
    }

    /// Wait until every zone has answered the writes and deletes that calls
    /// made so far did not wait for: before a process that wrote something ends,
    /// say. A server that failed one was told once more by then, if it is up. If
    /// it is not, the client goes on remembering it; a process that ends can ask
    /// for confirmation instead ([`Builder::confirm`](crate::Builder::confirm)).
    /// Calls that were given up are included, but with one zone not what they
    /// waited for themselves, such as a set.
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
        // Where every item goes, before anything is re-encoded: a batch whose
        // keys all land on one server is sent exactly as it was built.
        let whole = inner.whole(&inner.view(), &body)?;
        if let Some(seat) = whole {
            let waits = Arc::<Waits>::default();
            let work = inner.clone().change_at(
                seat,
                (Op::Batch, body.into()),
                waits.clone(),
                move |(_, replies)| Outcome::of(replies, n),
                |inner, body, waits| {
                    let ticket = Ticket::new(&inner);
                    Box::pin(async move { inner.staged(&body, &waits, &ticket).await })
                },
            );
            return Through::new(work, waits).await;
        }
        // On its own: a caller that stops waiting must not leave copies of
        // what it changed at home, nor what a server missed. But first from
        // here, for it to be queued before what the caller asks next.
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
        self.0.lock()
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
    /// Whether any parcel was split anew, and its items are elsewhere perhaps.
    sent_again: AtomicBool,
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
struct Parcels {
    by: BTreeMap<(usize, usize), Parcel>,
    /// The servers that are down, each with a [`Change`] they miss.
    skipped: Vec<(Arc<Seat>, Box<[u8]>, u64)>,
    /// The bits of the servers that each item goes to, if that is a change.
    told: Vec<u32>,
}

/// An item of a batch: its place there, op and body.
type Item<'a> = (u32, u8, &'a [u8]);

impl Parcels {
    fn put(
        &mut self,
        at: (usize, usize),
        seat: &Arc<Seat>,
        (i, op, item): Item<'_>,
        awaited: bool,
    ) {
        let parcel = self.by.entry(at).or_insert_with(|| Parcel {
            zone: at.0,
            seat: seat.clone(),
            enc: wire::BatchEncoder::default(),
            items: Vec::new(),
            awaited: false,
        });
        parcel.enc.push(op, item);
        parcel.items.push(i);
        parcel.awaited |= awaited;
    }

    /// Put an item whose answer is waited for in the parcel for the server of
    /// zone `zone` that has its key; which that is.
    fn ask(
        &mut self,
        inner: &Inner,
        view: &View,
        zone: usize,
        item: Item<'_>,
    ) -> Result<Arc<Seat>> {
        // An item that does not parse routes by its whole body, so that the
        // server it lands on refuses it.
        let key = wire::key_of(item.1, item.2);
        let to = inner.sends_to(view, zone, key);
        let (at, seat) = to.ok_or_else(|| refused_all(&view.zones[zone].name))?;
        self.put((zone, at), seat, item, true);
        Ok(seat.clone())
    }

    /// The same for a change, whether that is waited for or not; if the server is
    /// down only when it `must` go there. Where it goes, if it does.
    fn change<'a>(
        &mut self,
        inner: &Inner,
        view: &'a View,
        zone: usize,
        item: Item<'_>,
        awaited: bool,
        must: bool,
    ) -> Option<Place<'a>> {
        let (key, ttl) = change_of(item.1, item.2);
        let mut skipped = Vec::new();
        let to = inner.place(view, zone, key, must, &mut skipped);
        let skipped = skipped.into_iter().map(|seat| (seat, key.into(), ttl));
        self.skipped.extend(skipped);
        let to = to?;
        self.put((zone, to.at), to.seat, item, awaited);
        let i = item.0 as usize;
        if self.told.len() <= i {
            self.told.resize(i + 1, 0);
        }
        self.told[i] |= to.seat.bit;
        Some(to)
    }
}

/// What came of the items of a batch in each zone they were sent to.
struct Replies {
    /// The items' replies from the first zone, then from the second, ...
    got: Vec<Option<(u8, Bytes)>>,
    items: usize,
    /// How many zones there are, or 1 if none is asked for what another is.
    zones: usize,
    /// The items that failed somewhere after they may have been done there.
    lost: HashSet<u32>,
    failed: Option<Error>,
}

impl Replies {
    fn new(zones: usize, items: usize) -> Self {
        Self {
            got: vec![None; zones * items],
            items,
            zones,
            lost: HashSet::new(),
            failed: None,
        }
    }

    fn place(&self, zone: usize, item: u32) -> usize {
        let zone = if self.zones == 1 { 0 } else { zone };
        zone * self.items + item as usize
    }

    fn at(&self, zone: usize, item: u32) -> Option<&(u8, Bytes)> {
        self.got[self.place(zone, item)].as_ref()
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
                        let place = self.place(zone, i);
                        self.got[place] = Some((status, body));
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

/// The reply to an item of a batch, unless it is a miss.
fn found(reply: Option<&(u8, Bytes)>) -> Option<&(u8, Bytes)> {
    reply.filter(|(status, _)| *status != Status::NotFound as u8)
}

/// What an awaited parcel came to: its zone, its items, and their replies.
type Landed = (usize, Vec<u32>, Result<Bytes>);

impl Inner {
    /// The server of the only zone that has `key`, if one that is up does, and
    /// that is enough of a change to it.
    fn only<'a>(&self, view: &'a View, key: &[u8]) -> Option<&'a Arc<Seat>> {
        let [zone] = &*view.zones else { return None };
        let (_, seat) = self.owner(zone, key)?;
        (seat.node.is_up() && self.confirm.is_none()).then_some(seat)
    }

    /// The one server of a cluster of one zone that has every key in `body`,
    /// if there is one, and what it changes.
    fn whole(&self, view: &View, body: &Bytes) -> Result<Option<Arc<Seat>>> {
        let items = wire::frames(body)?;
        let [zone] = &*view.zones else {
            return Ok(None);
        };
        let mut only: Option<&Arc<Seat>> = None;
        for (op, item) in items {
            let key = wire::key_of(op, item);
            let changes = Op::from_u8(op).filter(|_| is_change(op));
            let seat = match changes {
                Some(_) => self.only(view, key),
                None => self.seat(zone, key).map(|(_, seat)| seat),
            };
            let Some(seat) = seat.filter(|seat| only.is_none_or(|o| Arc::ptr_eq(o, seat))) else {
                return Ok(None);
            };
            if let Some(op) = changes {
                self.changes.changed(key, !is_touch(op), seat.bit);
            }
            only = Some(seat);
        }
        Ok(only.cloned())
    }

    /// A batch in as many parcels as it takes, for as long as `waits` says that
    /// its caller does.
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
        let all = || (0u32..).zip(items).map(|(i, &(op, item))| (i, op, item));
        let mut parcels = Parcels::default();
        // The zones each item is read from.
        let mut reads = Vec::with_capacity(items.len());
        // The items that a server got at home which stands in for the key's own.
        let mut stood_in = HashSet::new();
        // The servers that decide each item that is decided at home.
        let mut decide = HashMap::new();
        // The keys of those.
        let mut at_home = HashSet::new();
        let zones = view.zones.len();
        // The zones that are to answer each delete.
        let mut asked = vec![false; zones * items.len()];
        for item in all() {
            let (i, op, body) = item;
            let (kind, key) = (kind(op), wire::key_of(op, body));
            if matches!(kind, Kind::Home) {
                at_home.insert(key);
                decide.insert(i, parcels.ask(self, view, HOME, item)?);
                reads.push((HOME, None));
                continue;
            }
            let (first, second) = self.reads(view, own, key);
            reads.push((first, second));
            if matches!(kind, Kind::Read) {
                parcels.ask(self, view, first, item)?;
                continue;
            }
            let is_del = matches!(kind, Kind::Del);
            // EXPIRE and PERSIST may need what the other says.
            let other = second.filter(|_| Op::from_u8(op).is_some_and(is_touch));
            for zone in 0..zones {
                let must = zone == first;
                let awaited = must || is_del || self.confirm.is_some() || other == Some(zone);
                match parcels.change(self, view, zone, item, awaited, must) {
                    Some(to) => {
                        asked[zone * items.len() + i as usize] = true;
                        if !to.is_own {
                            stood_in.insert(i);
                        }
                    }
                    None if must => return Err(refused_all(&view.zones[zone].name)),
                    None => {}
                }
            }
        }
        let settled = all().filter(|(_, op, item)| at_home.contains(wire::key_of(*op, item)));
        let errand = Arc::new(Errand {
            waits: waits.clone(),
            ticket: ticket.clone(),
            settled: settled.map(|(i, ..)| i).collect(),
            settled_again: AtomicBool::new(false),
            sent_again: AtomicBool::new(false),
            undecided: Mutex::default(),
        });
        let mut replies = Replies::new(zones, items.len());
        let sent = self.queue(view, all(), parcels, &errand, MOVES);
        replies.collect(sent.ok_or(Error::Closed)?).await;

        // Reads that found nothing in the first zone ask the second; and to copy
        // what they find, they ask how long it has left, at a place of its own.
        let n = items.len() as u32;
        let copies = items.len() <= wire::MAX_ITEMS / 2;
        let (since, asked_at) = (self.changes.now(), Instant::now());
        let mut parcels = Parcels::default();
        for (item, &(first, second)) in all().zip(&reads) {
            let (i, op, key) = item;
            let (Kind::Read, Some(second)) = (kind(op), second) else {
                continue;
            };
            let reply = replies.at(first, i);
            if op == Op::Ttl as u8 && reply.is_none_or(|(status, ttl)| is_brief(*status, ttl)) {
                parcels.ask(self, view, second, item)?;
            } else if op != Op::Ttl as u8 && found(reply).is_none() {
                if copies && reply.is_some() {
                    parcels.ask(self, view, second, (n + i, Op::Ttl as u8, key))?;
                }
                parcels.ask(self, view, second, item)?;
            }
        }
        let mut more = Replies::new(1, 0);
        if !parcels.by.is_empty() {
            more = Replies::new(1, 2 * items.len());
            let sent = self.dispatch(view, parcels, &errand, since, MOVES);
            more.collect(sent).await;
            replies.failed = replies.failed.take().or(more.failed.take());
        }
        let more = |i: u32| more.got.get(i as usize).and_then(Option::as_ref);

        let settled_again = errand.settled_again.load(Relaxed);
        let sent_again = errand.sent_again.load(Relaxed);
        // What changed at home, or may have, and the server that surely has it.
        let mut deleted = Vec::new();
        let mut copied = Vec::new();
        let start = answers.len();
        let mut lost = false;
        let mut unconfirmed = None;
        for ((i, op, item), &(first, second)) in all().zip(&reads) {
            let at = |zone: usize| replies.at(zone, i);
            let key = wire::key_of(op, item);
            let answer = match kind(op) {
                Kind::Home => at(HOME),
                Kind::Read if op == Op::Ttl as u8 => {
                    let answers = [more(i), at(first)].into_iter().flatten();
                    answers.max_by_key(|(status, ttl)| left(*status, ttl))
                }
                Kind::Read => {
                    let (reply, other) = (at(first), more(i));
                    if reply.is_some()
                        && let Some((_, value)) = found(other)
                        && let Some((_, ttl)) = found(more(n + i))
                        && let Ok(ttl) = wire::ttl_ms(ttl)
                    {
                        copied.push((first, key, value, until(asked_at, ttl)));
                    }
                    found(reply).or(found(other)).or(reply).or(other)
                }
                // The first zone has to have it, whatever the others say.
                Kind::Write => at(first).map(|answer| {
                    let other = || found(second.and_then(at));
                    found(Some(answer)).or_else(other).unwrap_or(answer)
                }),
                Kind::Del => {
                    let asked = |zone: &usize| asked[zone * items.len() + i as usize];
                    let zones = || (0..zones).filter(asked);
                    let all = self.confirm.is_some() || zones().all(|zone| at(zone).is_some());
                    let found = zones().find_map(|zone| found(at(zone)));
                    at(first).filter(|_| all).map(|none| found.unwrap_or(none))
                }
            };
            let has = |zone| {
                let status = at(zone).and_then(|(status, _)| Status::from_u8(*status));
                status.is_some_and(Status::is_answer)
            };
            // If the first refused it that is what the slot says.
            if self.confirm.is_some() && is_change(op) && (at(first).is_none() || has(first)) {
                let is_own = |zone| zone != HOME || !stood_in.contains(&i);
                let result = self.confirmed(view, |zone| has(zone) && is_own(zone));
                unconfirmed = unconfirmed.or(result.err());
            }
            let changed = match answer {
                Some((status, _)) => *status == Status::Ok as u8,
                None => replies.lost.contains(&i),
            } || settled_again;
            if matches!(kind(op), Kind::Home) && changed {
                let by = decide.get(&i).filter(|_| answer.is_some() && !sent_again);
                deleted.push((key, by.map(|seat| &**seat)));
            }
            match answer {
                Some(answer) => answers.push(answer.clone()),
                None => lost = true,
            }
        }
        if !deleted.is_empty() && zones > 1 {
            // What changed at home is gone from the other zones, as in `at_home`.
            let _turns = self.turns.of(deleted.iter().map(|(key, _)| *key));
            let fills = self.filling.read();
            deleted.iter().for_each(|(key, _)| fills.changed(key));
            self.del_elsewhere(view, HOME, deleted.iter().copied(), true, ticket);
        }
        self.copy_all(view, &copied, since, ticket);
        if lost {
            answers.truncate(start);
            return Err(replies.failed.unwrap_or(Error::Closed));
        }
        unconfirmed.map_or(Ok(()), Err)
    }

    /// As [`copy`](Self::copy), of what each zone is to have: the key, the value
    /// and until when that is there.
    fn copy_all(
        self: &Arc<Self>,
        view: &View,
        found: &[(usize, &[u8], &Bytes, Option<Instant>)],
        since: Stamp,
        ticket: &Arc<Ticket>,
    ) {
        if found.is_empty() {
            return;
        }
        let _turns = self.turns.of(found.iter().map(|(_, key, ..)| *key));
        let mut by: BTreeMap<(usize, usize), (&Arc<Seat>, wire::BatchEncoder, usize)> =
            BTreeMap::new();
        for &(zone, key, value, until) in found {
            let Some((at, seat)) = self.owner(&view.zones[zone], key) else {
                continue;
            };
            if !seat.node.is_up() || is_integer(value) || !self.changes.is_same(key, since) {
                continue;
            }
            let add = wire::encode_set_xf(key, value, copy_ttl(until), 0);
            let (_, enc, size) = by
                .entry((zone, at))
                .or_insert((seat, Default::default(), 0));
            enc.push(Op::Add as u8, &add);
            *size += add.len();
            if *size >= COPIES_SIZE {
                *size = 0;
                let full = std::mem::take(enc).finish();
                self.leave(seat, Op::Batch, full.into(), None, ticket);
            }
        }
        for (seat, enc, _) in by.into_values().filter(|(_, enc, _)| !enc.is_empty()) {
            self.leave(seat, Op::Batch, enc.finish().into(), None, ticket);
        }
    }

    /// Queue the parcels that `items` were put in, in their turn; `None` if the
    /// caller went on.
    fn queue<'a>(
        self: &Arc<Self>,
        view: &View,
        items: impl Iterator<Item = Item<'a>> + Clone,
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
        let writes = items.clone().filter(|&(_, op, _)| several && is_change(op));
        let _turns = self
            .turns
            .of(writes.map(|(_, op, item)| wire::key_of(op, item)));
        let fills = self.filling.read();
        for (i, op, item) in items {
            if let Some(op) = Op::from_u8(op) {
                let key = wire::key_of(op as u8, item);
                if is_change(op as u8) {
                    let told = parcels.told.get(i as usize).copied().unwrap_or(0);
                    self.changes.changed(key, !is_touch(op), told);
                }
                let asked = fills.asked(op, key, item);
                if !asked.is_empty() {
                    errand.undecided.lock().extend(asked);
                }
            }
        }
        let since = self.changes.now();
        Some(self.dispatch(view, parcels, errand, since, moves))
    }

    /// Queue every parcel, and hand back those that are waited for.
    fn dispatch(
        self: &Arc<Self>,
        view: &View,
        parcels: Parcels,
        errand: &Arc<Errand>,
        since: Stamp,
        moves: usize,
    ) -> JoinSet<Vec<Landed>> {
        let miss = Miss::new(false, since);
        for (seat, key, ttl) in parcels.skipped {
            self.missed(&seat, &[(&key, ttl)], miss, &errand.ticket);
        }
        let mut tasks = JoinSet::new();
        for parcel in parcels.by.into_values() {
            let body = parcel.enc.finish();
            if !parcel.awaited {
                self.leave(
                    &parcel.seat,
                    Op::Batch,
                    body.into(),
                    Some(miss),
                    &errand.ticket,
                );
                continue;
            }
            let post = Post::new(self, &parcel.seat, Op::Batch, body.clone().into());
            let (inner, errand) = (self.clone(), errand.clone());
            let name = view.zones[parcel.zone].name.clone();
            let to = (name, parcel.zone);
            tasks.spawn(async move {
                let landing =
                    inner.land_parcel(to, post, (body, parcel.items), errand, miss, moves);
                landing.await
            });
        }
        tasks
    }

    /// The answer to a parcel. One that was not sent, as its connection was lost
    /// or its server is another by now, is split anew over those of its zone.
    fn land_parcel(
        self: Arc<Self>,
        (name, zone): (Box<str>, usize),
        post: Post,
        (body, items): (Bytes, Vec<u32>),
        errand: Arc<Errand>,
        miss: Miss,
        moves: usize,
    ) -> Pin<Box<dyn Future<Output = Vec<Landed>> + Send>> {
        // Boxed by type: it calls itself.
        Box::pin(async move {
            let seat = post.seat.clone();
            let ticket = &errand.ticket;
            if let Ok(result) = self.land_change(post, &body, miss, ticket).await {
                return vec![(zone, items, result.map(|(_, body)| body))];
            }
            let Some(mut sent) = self.parcel_again(&name, &body, &items, &errand, moves) else {
                self.unsent(&seat, &changes_of(Op::Batch, &body), miss, ticket);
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
        errand.sent_again.store(true, Relaxed);
        let view = self.view();
        let at = view.zone(name)?;
        let frames: Vec<_> = wire::frames(body).ok()?.collect();
        let mut parcels = Parcels::default();
        let all = frames
            .iter()
            .zip(items)
            .map(|(&(op, item), &i)| (i, op, item));
        for item in all.clone() {
            let (i, op, _) = item;
            if !is_change(op) {
                parcels.ask(self, &view, at, item).ok()?;
                continue;
            }
            parcels.change(self, &view, at, item, true, true)?;
            if errand.settled.contains(&i) {
                errand.settled_again.store(true, Relaxed);
            } else {
                for zone in (0..view.zones.len()).filter(|&zone| zone != at) {
                    parcels.change(self, &view, zone, item, false, false);
                }
            }
        }
        self.queue(&view, all, parcels, errand, moves)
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
