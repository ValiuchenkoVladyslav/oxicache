//! A cluster of independent servers, the way memcached clients use them: the
//! client picks the server for every key by consistent hashing (the ring in
//! `src/ring.rs`), and the servers know nothing of each other.
//!
//! Every server says what it is called and which zone it is in. The servers of
//! one zone split the keys; each zone holds them all, so that when one cannot
//! answer another can. Which zone a request goes to is in `src/route.rs`;
//! here is who the servers are ([`View`]), how that is kept up to date
//! ([`Inner::settle`]), and which of them are up ([`Failover`]).

use std::collections::{BTreeMap, BTreeSet};
use std::io::ErrorKind;
use std::num::NonZeroU32;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, PoisonError, RwLock, Weak};
use std::time::Duration;

use oxicache_wire::{self as wire, Op, Status};
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::sync::{Mutex, Notify, watch};
use tokio::task::JoinSet;
use tokio::time::Instant;

use crate::cmd::{Bucket, Incr, TakeTokens};
use crate::dns::{Answer, Dns, Members};
use crate::ring::Ring;
use crate::route::{Filling, Tickets, Turns, Via};
use crate::{Addr, Body, Client, Error, Expiry, Get, Reply, Result, Set, Tcp, Who, lz4, ttl_ms};

/// What a cluster does with a server it cannot reach, as memcached
/// clients that eject hosts do: after `failures` connection failures in a
/// row (refused, reset, closed) the server is dropped from the ring, so its
/// keys go to the other servers of its zone, and `retry` later it is let back
/// in. When a zone has no server left, requests go to the other zones.
/// One answer of any kind (a value, a miss, even a refusal) puts it back at
/// once and clears the count.
///
/// A failure is a connection that was lost or a connect attempt that
/// failed, not a call: the calls one lost connection fails together are
/// one failure between them. An attempt fails if it takes longer than 5 s to
/// reach the server (for each address it has, and for the TLS handshake),
/// and it is a failure even if the calls that waited for it gave up sooner.
///
/// A connection that calls wait on and that brings nothing for
/// [`Tcp::silence`], 5 s by default, is lost too: a machine that lost its
/// power or its network does not hang up. A single call has no timeout.
/// Bound one with `tokio::time::timeout`, which leaves the connection in step
/// (a dropped call's answer is read and discarded) and is not a failure: the
/// server stays in the ring. A write cut short so may still be applied.
///
/// Dropping a server moves its keys, and moves them back when it returns,
/// so a value written while it was out is not the one a later read finds:
/// an entry can go stale across an outage, the same trade memcached makes.
/// [`Builder::failover`] takes `None` for clusters that would rather
/// see the error than the stale value.
#[derive(Clone, Copy, Debug)]
pub struct Failover {
    /// Connection failures in a row before the server is dropped. Counts
    /// above 65 535 are taken as 65 535, the most the cluster keeps.
    pub failures: NonZeroU32,
    /// How long a dropped server stays out of the ring.
    pub retry: Duration,
}

impl Default for Failover {
    /// Two failures in a row, back in after 30 s.
    fn default() -> Self {
        Self {
            failures: NonZeroU32::new(2).expect("2 is not zero"),
            retry: Duration::from_secs(30),
        }
    }
}

/// The server at one address: its client, and what the failure policy knows
/// about it. Who it is, it says itself ([`Client::who`]).
pub(crate) struct Node {
    addr: Addr,
    pub(crate) client: Client,
    /// The client's [`setbacks`](Client::setbacks) count as of the last
    /// failure counted, so that the other calls that failed with it are
    /// not counted again.
    counted: AtomicU64,
    /// Failures since the last answer and, when the server is dropped, the
    /// millisecond after the cluster's epoch it may be tried again. One
    /// word, so an answering call and a failing call cannot interleave into
    /// "dropped, with a clear count", which no later answer would clear.
    health: AtomicU64,
    /// Bytes of the requests to it that nobody waits for; see
    /// `src/route.rs`.
    pub(crate) behind: AtomicUsize,
}

/// Bits of [`Node::health`] holding the retry deadline; the rest count the
/// failures. 2^48 ms is 8900 years of uptime, and a count is only ever
/// compared with a limit, so both saturate rather than wrap.
const DEADLINE_BITS: u32 = 48;
const DEADLINE_MAX: u64 = (1 << DEADLINE_BITS) - 1;
const FAILURES_MAX: u32 = (u64::MAX >> DEADLINE_BITS) as u32;

/// The failures `policy` drops a server after, within what the count can
/// hold: a limit above it could never be reached.
fn limit(policy: Failover) -> u32 {
    policy.failures.get().min(FAILURES_MAX)
}

/// A server that has never failed: in the ring, with nothing to forgive.
const HEALTHY: u64 = 0;

fn health(failures: u32, deadline: u64) -> u64 {
    (u64::from(failures.min(FAILURES_MAX)) << DEADLINE_BITS) | deadline.min(DEADLINE_MAX)
}

fn failures(health: u64) -> u32 {
    (health >> DEADLINE_BITS) as u32
}

fn deadline(health: u64) -> u64 {
    health & DEADLINE_MAX
}

impl Node {
    /// Whether the server is in the ring, reading the clock only if it
    /// has a drop-out deadline at all: a healthy server's is 0, which no
    /// reading is below.
    #[inline]
    pub(crate) fn is_up(&self, now: impl FnOnce() -> u64) -> bool {
        let d = deadline(self.health.load(Relaxed));
        d == 0 || d <= now()
    }

    /// The server answered, whatever it answered: it is up, and whatever
    /// it failed with before does not count any more.
    fn answered(&self) {
        // Store only when there is something to clear, so the common path
        // does not write a line every other caller reads.
        if self.health.load(Relaxed) != HEALTHY {
            self.health.store(HEALTHY, Relaxed);
        }
        let failed = self.client.failed();
        if self.counted.load(Relaxed) < failed {
            self.counted.fetch_max(failed, Relaxed);
        }
    }

    /// Count a connect attempt that failed after every call waiting for it
    /// had given up, so that none of them reported it: as of when it did, so
    /// that one long past does not drop a server that may be back. Whether
    /// that is one to look for elsewhere, as for [`failed`](Self::failed).
    fn unreported(&self, inner: &Inner) -> bool {
        let failed = self.client.failed();
        if self.counted.load(Relaxed) >= failed || self.counted.fetch_max(failed, Relaxed) >= failed
        {
            return false;
        }
        let at = self.client.failed_at().duration_since(inner.epoch);
        self.failed(inner.failover, at.as_millis() as u64)
    }

    /// Whether a call that failed for want of a connection failed with a
    /// connection loss or connect attempt not counted yet, and if so count
    /// it: one lost connection fails every call queued on it, and it is
    /// one failure. A dead client records nothing more, and each of its
    /// calls counts.
    fn new_setback(&self) -> bool {
        if self.client.is_dead() {
            return true;
        }
        let seen = self.client.setbacks();
        self.counted.fetch_max(seen, Relaxed) < seen
    }

    /// One connection failure; drops the server once they add up. Whether
    /// the server is one to look for elsewhere: it was dropped, or there is
    /// no policy that ever would.
    fn failed(&self, failover: Option<Failover>, now: u64) -> bool {
        let mut seen = self.health.load(Relaxed);
        loop {
            let failures = failures(seen) + 1;
            let (deadline, gone) = match failover {
                Some(policy) if failures >= limit(policy) => {
                    (now.saturating_add(retry(policy)), true)
                }
                // Below the limit the server stays where it is, in the ring
                // or in a drop-out window it is already serving.
                _ => (deadline(seen), failover.is_none()),
            };
            match self.health.compare_exchange_weak(
                seen,
                health(failures, deadline),
                Relaxed,
                Relaxed,
            ) {
                Ok(_) => return gone,
                // Another call moved the word first; count from what it left.
                Err(current) => seen = current,
            }
        }
    }

    /// The server was down when it was first tried: it starts out of the
    /// ring rather than costing the first keys that hash to it a failure.
    fn start_down(&self, failover: Option<Failover>, now: u64) {
        // What failed so far is behind the drop; a later call that shares
        // that attempt's outcome is not news.
        self.counted.fetch_max(self.client.setbacks(), Relaxed);
        if let Some(policy) = failover {
            self.drop_out(policy, now);
        }
    }

    /// Out of the ring for a whole retry window, with the count at the
    /// limit so that one failure after it re-drops the server.
    fn drop_out(&self, policy: Failover, now: u64) {
        self.health.store(
            health(limit(policy), now.saturating_add(retry(policy))),
            Relaxed,
        );
    }
}

fn retry(policy: Failover) -> u64 {
    u64::try_from(policy.retry.as_millis()).unwrap_or(u64::MAX)
}

/// Whether an error says the server is not answering, as opposed to
/// answering something the call did not want. A refused token counts: the
/// client behind it is dead, so this server is out until it is replaced. So
/// does one that does not say who it is.
pub(crate) fn unreachable(e: &Error) -> bool {
    matches!(
        e,
        Error::Io(_)
            | Error::Closed
            | Error::InvalidStatus(_)
            | Error::Identity(_)
            | Error::Status {
                status: Status::Unauthorized,
                ..
            }
    )
}

/// What a [`Cluster::builder`] is given: how to connect to the server at a
/// host and port.
type Open = dyn Fn(&str, u16) -> Tcp + Send + Sync;

/// The server at `addr`, not connected yet, and who it was if that is known.
fn node(open: &Open, addr: &Addr, news: &Arc<Notify>, who: Option<Who>) -> Arc<Node> {
    let (host, port) = addr.host_port();
    Arc::new(Node {
        addr: addr.clone(),
        client: Client::new(addr.clone(), open(&host, port), news.clone(), who),
        counted: AtomicU64::new(0),
        health: AtomicU64::new(HEALTHY),
        behind: AtomicUsize::new(0),
    })
}

/// A server with a place on its zone's ring.
pub(crate) struct Seat {
    pub(crate) name: Box<str>,
    pub(crate) zone: Box<str>,
    /// The number the client gave who it is: what is sent to it goes to this
    /// server, or nowhere ([`Client::start`]).
    pub(crate) who: u64,
    pub(crate) node: Arc<Node>,
}

/// The servers that split the keys of one copy, and the ring over them.
pub(crate) struct Zone {
    pub(crate) name: Box<str>,
    /// Empty if every server that says it is in this zone was refused.
    seats: Box<[Arc<Seat>]>,
    ring: Ring,
}

impl Zone {
    pub(crate) fn is_up(&self, now: impl Fn() -> u64) -> bool {
        self.seats.iter().any(|s| s.node.is_up(&now))
    }

    /// The shortest any of its servers took to answer; see
    /// [`Client::fastest`].
    fn fastest(&self) -> u64 {
        let took = self.seats.iter().map(|s| s.node.client.fastest());
        took.min().unwrap_or(u64::MAX)
    }
}

/// The servers of a cluster and their rings. Never changed, only replaced as
/// a whole; a call keeps the servers it started with, and so their
/// connections, until it is answered.
pub(crate) struct View {
    /// Every address there is, in the order given.
    nodes: Box<[Arc<Node>]>,
    /// Those of them that have a place on a ring, in the same order.
    seats: Box<[Arc<Seat>]>,
    /// Every zone a server says it is in, by name.
    pub(crate) zones: Box<[Zone]>,
}

impl View {
    fn new(nodes: Vec<Arc<Node>>, seats: Vec<Arc<Seat>>) -> Self {
        // Those of servers that were refused as well: what the home zone is
        // does not depend on who is in it.
        let mut zones: BTreeMap<Box<str>, Vec<Arc<Seat>>> = nodes
            .iter()
            .filter_map(|n| Some((n.client.who()?.identity.zone.clone(), Vec::new())))
            .collect();
        for seat in &seats {
            zones
                .entry(seat.zone.clone())
                .or_default()
                .push(seat.clone());
        }
        let zone = |(name, seats): (Box<str>, Vec<Arc<Seat>>)| {
            let names: Vec<&str> = seats.iter().map(|s| &*s.name).collect();
            Zone {
                name,
                ring: Ring::new(&names),
                seats: seats.into(),
            }
        };
        Self {
            zones: zones.into_iter().map(zone).collect(),
            nodes: nodes.into(),
            seats: seats.into(),
        }
    }

    /// Whether some address has no place on a ring: it never answered, or it
    /// was refused, or it is another of a server that has one.
    fn has_spare(&self) -> bool {
        self.seats.len() < self.nodes.len()
    }
}

pub(crate) struct Inner {
    /// Replaced by [`settle`](Self::settle), and by nothing else; see
    /// [`View`].
    view: RwLock<Arc<View>>,
    /// Held while the view is made anew: the names more than one server goes
    /// by, and who they are.
    refused: Mutex<BTreeMap<Box<str>, String>>,
    failover: Option<Failover>,
    /// The zone to read from; the fastest if none was given.
    zone: Option<Box<str>>,
    /// The longest encoded value stored as it is; [`lz4::OFF`] for any.
    pub(crate) compress_above: usize,
    /// What the retry deadline in [`Node::health`] counts milliseconds from.
    epoch: Instant,
    /// Told when a server is dropped, and when the cluster is: what
    /// [`watch`] waits on between lookups, if anything does.
    wake: Arc<Notify>,
    /// Told when a server says it is another than before, or is dropped, and
    /// when the cluster is: what [`keep`] waits on.
    news: Arc<Notify>,
    /// How many requests are under way that no caller waits for.
    pub(crate) behind: watch::Sender<Tickets>,
    pub(crate) filling: Filling,
    pub(crate) turns: Turns,
}

impl Inner {
    pub(crate) fn now(&self) -> u64 {
        self.epoch.elapsed().as_millis() as u64
    }

    pub(crate) fn view(&self) -> Arc<View> {
        self.with_view(Arc::clone)
    }

    pub(crate) fn with_view<T>(&self, f: impl FnOnce(&Arc<View>) -> T) -> T {
        f(&self.view.read().unwrap_or_else(PoisonError::into_inner))
    }

    /// The server of `zone` that has `key` right now, its place there, and
    /// whether it is up; if the whole zone is down, the key's own server.
    /// `None` if the zone has none. `now` is called only when a server in the
    /// way has been dropped, so routing over healthy servers never reads the
    /// clock.
    pub(crate) fn seat<'a>(
        &self,
        zone: &'a Zone,
        key: &[u8],
        now: &impl Fn() -> u64,
    ) -> Option<(usize, &'a Arc<Seat>, bool)> {
        loop {
            let at = match zone.seats.len() {
                0 => return None,
                1 => 0,
                _ => zone.ring.locate(key, |i| zone.seats[i].node.is_up(now)),
            };
            let seat = &zone.seats[at];
            if !seat.node.unreported(self) {
                return Some((at, seat, seat.node.is_up(now)));
            }
            // Dropped just now: the key may have moved.
            self.dropped();
        }
    }

    /// The zone to read from, and to have written before a write is done: the
    /// one given or the fastest, or if that is down the one after it.
    pub(crate) fn own(&self, view: &View) -> usize {
        let zones = &view.zones;
        if zones.len() < 2 {
            return 0;
        }
        let given = |name: &str| zones.iter().position(|z| &*z.name == name);
        let at = match self.zone.as_deref().and_then(given) {
            Some(at) => at,
            // Of those that are up; and before any was timed, the home zone.
            None => {
                let up = (0..zones.len()).filter(|&at| zones[at].is_up(|| self.now()));
                up.min_by_key(|&at| zones[at].fastest()).unwrap_or(0)
            }
        };
        if zones[at].is_up(|| self.now()) {
            at
        } else {
            self.other(view, at).unwrap_or(at)
        }
    }

    /// The zone to turn to when `own` does not have it: the first by name that
    /// is up, which is the home zone unless that is the one.
    pub(crate) fn other(&self, view: &View, own: usize) -> Option<usize> {
        (0..view.zones.len()).find(|&at| at != own && view.zones[at].is_up(|| self.now()))
    }

    /// A server was dropped: DNS may know where it is now, and another
    /// address of the same server may do.
    fn dropped(&self) {
        self.wake.notify_one();
        self.news.notify_one();
    }

    /// Feed one call's outcome to the failure policy.
    pub(crate) fn note<T>(&self, node: &Node, result: &Result<T>) {
        match result {
            Err(e) if unreachable(e) => {
                if node.new_setback() && node.failed(self.failover, self.now()) {
                    self.dropped();
                }
            }
            // Refused here, unsent: it says nothing about the server.
            Err(Error::RequestTooLarge(_)) => {}
            _ => node.answered(),
        }
    }

    /// Give every server that says who it is its place, by what they say now.
    ///
    /// In a task of its own: a caller may stop being polled halfway, and must
    /// not keep the others from it.
    pub(crate) async fn settle(self: &Arc<Self>) {
        let inner = self.clone();
        let settling = async move { inner.replace(Vec::new(), &BTreeSet::new()).await };
        // Cancelled only with the runtime, and then nobody is left to serve.
        if let Err(e) = tokio::spawn(settling).await
            && let Ok(panic) = e.try_into_panic()
        {
            std::panic::resume_unwind(panic);
        }
    }

    /// Add the servers `joined` and take those at the addresses in `left` out;
    /// the others keep their connection and their health. Then
    /// [`settle`](Self::settle).
    ///
    /// One name is one server. A name that comes from several addresses is one
    /// server with as many addresses if the instance is the same, and one of
    /// them is used. If it is not, all of them are asked anew: a server that
    /// moved no longer answers at its old address. If more than one does, two
    /// servers were given one name, and since no client could say which has
    /// the keys, none of them is used until that changes.
    async fn replace(&self, joined: Vec<Arc<Node>>, left: &BTreeSet<Addr>) {
        // One at a time, and the view does not change meanwhile.
        let mut refused = self.refused.lock().await;
        let old = self.view();
        let mut nodes: Vec<_> = old.nodes.to_vec();
        nodes.retain(|n| !left.contains(&n.addr));
        nodes.extend(joined);

        let mut named: BTreeMap<Box<str>, Vec<usize>> = BTreeMap::new();
        for (at, node) in nodes.iter().enumerate() {
            if let Some(who) = node.client.who() {
                let name = who.identity.name.clone();
                named.entry(name).or_default().push(at);
            }
        }
        let mut seated = BTreeSet::new();
        let mut now_refused = BTreeMap::new();
        for (name, at) in named {
            match self.choose(&old, &nodes, &name, &at).await {
                Ok(at) => _ = seated.insert(at),
                Err(who) => {
                    if refused.get(&name) != Some(&who) {
                        #[cfg(feature = "tracing")]
                        tracing::error!("{who}");
                    }
                    now_refused.insert(name, who);
                }
            }
        }
        *refused = now_refused;

        // Read again, together: one that became another meanwhile is news,
        // and has this done over.
        let mut names = BTreeSet::new();
        let seats: Vec<_> = seated
            .into_iter()
            .filter_map(|at| {
                let node = &nodes[at];
                let who = node.client.who()?;
                names.insert(who.identity.name.clone()).then(|| {
                    Arc::new(Seat {
                        name: who.identity.name.clone(),
                        zone: who.identity.zone.clone(),
                        who: who.number,
                        node: node.clone(),
                    })
                })
            })
            .collect();
        let view = Arc::new(View::new(nodes, seats));
        *self.view.write().unwrap_or_else(PoisonError::into_inner) = view;
    }

    /// Which of the servers `at` is the one called `name`, or why none is.
    async fn choose(
        &self,
        old: &View,
        nodes: &[Arc<Node>],
        name: &str,
        at: &[usize],
    ) -> std::result::Result<usize, String> {
        let [first, _, ..] = *at else {
            return Ok(at[0]);
        };
        // The one that has the place keeps it if nothing speaks against it.
        let has_it = |&at: &usize| {
            let mut seats = old.seats.iter();
            seats.any(|s| &*s.name == name && Arc::ptr_eq(&s.node, &nodes[at]))
        };
        let instances = |at: &[usize]| -> BTreeSet<u64> {
            let who = at.iter().filter_map(|&at| nodes[at].client.who());
            who.map(|w| w.identity.instance).collect()
        };
        let mut at = at.to_vec();
        if instances(&at).len() > 1 {
            let mut asked = JoinSet::new();
            for &at in &at {
                let node = nodes[at].clone();
                asked.spawn(async move { (at, there(&node).await) });
            }
            let mut up = Vec::new();
            while let Some(answer) = asked.join_next().await {
                let Ok((at, answered)) = joined(answer) else {
                    continue;
                };
                let who = nodes[at].client.who();
                if answered && who.is_some_and(|w| &*w.identity.name == name) {
                    up.push(at);
                }
            }
            up.sort_unstable();
            if instances(&up).len() > 1 {
                let addrs: Vec<_> = up.iter().map(|&at| nodes[at].addr.to_string()).collect();
                return Err(format!(
                    "servers refused: those at {} are all named {name:?}",
                    addrs.join(" and ")
                ));
            }
            if !up.is_empty() {
                at = up;
            }
        } else {
            let now = self.now();
            let up = at.iter().filter(|&&at| nodes[at].is_up(|| now));
            let up: Vec<_> = up.copied().collect();
            if !up.is_empty() {
                at = up;
            }
        }
        let kept = at.iter().copied().find(has_it);
        Ok(kept.or(at.first().copied()).unwrap_or(first))
    }
}

/// Whether a server answers a ping in reasonable time.
async fn there(node: &Node) -> bool {
    let ping = tokio::time::timeout(JOIN_TIMEOUT, node.client.ping()).await;
    matches!(ping, Ok(Ok(())))
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.dropped();
    }
}

/// Keep the rings at what the servers say of themselves, and every `retry`
/// ask those without a place on one: it may be up by now, or have a name of
/// its own. Ends once the cluster is gone.
async fn keep(inner: Weak<Inner>, news: Arc<Notify>, retry: Duration) {
    let mut asked = Instant::now();
    loop {
        let due = {
            let Some(inner) = inner.upgrade() else { return };
            inner.with_view(|v| v.has_spare())
        };
        let ask = tokio::select! {
            () = tokio::time::sleep_until(asked + retry), if due => true,
            () = news.notified() => false,
        };
        let Some(inner) = inner.upgrade() else { return };
        if ask {
            let view = inner.view();
            let mut pings = JoinSet::new();
            for node in &view.nodes {
                if !view.seats.iter().any(|s| Arc::ptr_eq(&s.node, node)) {
                    let node = node.clone();
                    pings.spawn(async move {
                        if there(&node).await {
                            node.answered();
                        }
                    });
                }
            }
            while pings.join_next().await.is_some() {}
            asked = Instant::now();
        }
        inner.settle().await;
    }
}

/// The least time between two lookups when failing servers ask for them;
/// a second failure within it waits for its end.
const LOOKUP_GAP: Duration = Duration::from_secs(5);
/// How long a server may take to answer a ping before the others go on
/// without it: when a cluster connects, and when DNS adds one.
const JOIN_TIMEOUT: Duration = Duration::from_secs(2);
/// How long a cluster of which no server answers takes to say so, unless they
/// all fail before.
const OPEN_TIMEOUT: Duration = Duration::from_secs(10);
/// The shortest wait [`keep`] is given, for a policy that has none.
const RETRY_MIN: Duration = Duration::from_millis(100);
/// The longest: none a clock could not add.
const RETRY_MAX: Duration = Duration::from_secs(365 * 24 * 3600);

/// Look `dns` up again `refresh` after the last scheduled lookup, and
/// sooner when a server is dropped, and keep the ring at what [`Members`]
/// makes of the answers after `first`. Ends once the cluster is gone.
async fn watch(
    inner: Weak<Inner>,
    wake: Arc<Notify>,
    mut dns: Dns,
    open: Box<Open>,
    first: Answer,
) {
    let Some(news) = inner.upgrade().map(|i| i.news.clone()) else {
        return;
    };
    let mut members = Members::new(&first.servers, dns.remove_after);
    let mut refresh = first.refresh;
    let mut last = Instant::now();
    let mut due = last + refresh;
    loop {
        let scheduled = tokio::select! {
            () = tokio::time::sleep_until(due) => true,
            () = wake.notified() => {
                if inner.strong_count() == 0 {
                    return;
                }
                let soon = last + LOOKUP_GAP;
                tokio::time::sleep_until(soon.min(due)).await;
                due <= soon
            }
        };
        // Failures up to now are what this lookup answers.
        let _ = tokio::time::timeout(Duration::ZERO, wake.notified()).await;
        if inner.strong_count() == 0 {
            return;
        }
        let answer = dns.lookup().await;
        last = Instant::now();
        if let Ok(answer) = &answer {
            refresh = answer.refresh;
        }
        if scheduled {
            due = last + refresh;
        }
        let mut change = match answer {
            Ok(answer) => members.answer(&answer.servers, scheduled),
            // Not an answer: the servers there are stay.
            Err(_e) => {
                #[cfg(feature = "tracing")]
                tracing::warn!(error = %_e, "discovery failed, keeping the servers");
                continue;
            }
        };
        let mut was = BTreeMap::new();
        // A refused token, say, kills a client for good, but the server may
        // be another by now: it leaves and joins anew.
        {
            let Some(inner) = inner.upgrade() else { return };
            for node in &inner.view().nodes {
                if node.client.is_dead() && change.left.insert(node.addr.clone()) {
                    change.joined.push(node.addr.clone());
                    // Until it says otherwise it is who it was: its zone is
                    // still there, and may be the home zone.
                    if let Some(who) = node.client.who() {
                        was.insert(node.addr.clone(), who);
                    }
                }
            }
        }
        if change.joined.is_empty() && change.left.is_empty() {
            continue;
        }
        let mut pings = JoinSet::new();
        for addr in &change.joined {
            let node = node(&*open, addr, &news, was.remove(addr));
            pings.spawn(async move {
                let up = there(&node).await;
                #[cfg(feature = "tracing")]
                if !up {
                    tracing::warn!(server = %node.addr, "a server joins down");
                }
                (node, up)
            });
        }
        let joined = pings.join_all().await;
        let Some(inner) = inner.upgrade() else { return };
        for (node, _) in joined.iter().filter(|(_, up)| !up) {
            node.start_down(inner.failover, inner.now());
        }
        let nodes = joined.into_iter().map(|(n, _)| n).collect();
        inner.replace(nodes, &change.left).await;
        #[cfg(feature = "tracing")]
        tracing::info!(joined = ?change.joined, left = ?change.left, "servers changed");
    }
}

/// One or more servers with the keyspace spread over them, in one or more
/// zones that each hold all of it.
///
/// Cheap to clone, shared by any number of tasks, one pipelined connection
/// per server.
///
/// It is given addresses, and the servers say the rest: each has a name, which
/// places its keys on the ring of its zone, and a zone. So all clients agree on
/// where a key lives however each of them reaches the servers, and one that
/// moves to another address keeps its keys. [`discover`](Self::discover) takes
/// the addresses from DNS and follows it.
///
/// An address is a [`SocketAddr`](std::net::SocketAddr), `ip:port`, `[ipv6]:port` or `host:port`. A
/// host name is looked up again on every reconnect, so a server that moves
/// to a new address is followed. A server on the same machine can be reached at
/// the absolute path of its Unix socket (`--unix-socket`), for less CPU per
/// request, and without TLS.
///
/// ```ignore
/// let c = Cluster::connect(["10.0.0.1:4433", "cache-b:4433"], "s3cret").await?;
/// c.set("user:7", &user).await?;
/// let user = c.get::<User>("user:7").await?;
/// ```
///
/// # Zones
///
/// A client reads from its own zone ([`Builder::zone`]), and from one other if
/// that misses or fails. A write goes to every zone and waits for the own one;
/// [`flush`](Self::flush) waits for the rest. A [`del`](Self::del) waits for
/// all of them and fails if one that is up does not confirm it.
///
/// What has to be decided in one place is decided in the *home* zone, the one
/// whose name sorts first: [`Set::if_absent`], [`getdel`](Self::getdel),
/// [`incr`](Self::incr), [`decr`](Self::decr) and
/// [`take_tokens`](Self::take_tokens). They fail while all of that zone is
/// down. A client that starts then has not heard of the zone, and takes the
/// next one for it until the first of its servers answers. So does one that
/// follows DNS once that has not named any server of the zone for
/// [`Dns::remove_after`] lookups: the zone is gone, not down.
///
/// A lease is one zone's, and so is what it promises. The value is stored in
/// the others after that zone took it, and may get there after a delete another
/// client made in between.
///
/// Each zone draws for itself whether a read refreshes a value early
/// ([`Set::early`]), and a read is only told to if both it asks do. That comes
/// later than with one zone, and more rarely; a [lease](Get::lease) asks one.
///
/// Zones can drift apart: one that was unreachable has missed writes and
/// deletes, and clients that write one key at the same moment may leave each
/// zone with the value of another. Nothing repairs that, so give entries a
/// TTL.
///
/// # Failures
///
/// The [`Failover`] policy drops a server that cannot be reached or falls
/// silent ([`Tcp::silence`]), and its keys move on to the other
/// servers of its zone, where they start cold.
///
/// A server that gives no name and zone, being older than this client, is
/// refused, and so are two that go by one name: neither has a place in the
/// cluster until that changes. (One server given under two addresses is
/// fine; one of them is used.)
#[derive(Clone)]
pub struct Cluster {
    pub(crate) inner: Arc<Inner>,
}

/// Which servers a [`Cluster::builder`] connects to: made from a list of
/// addresses, or from a [`Dns`].
pub struct Servers(Source);

enum Source {
    Listed(Vec<String>),
    Dns(Dns),
}

impl From<Dns> for Servers {
    fn from(dns: Dns) -> Self {
        Self(Source::Dns(dns))
    }
}

impl<I> From<I> for Servers
where
    I: IntoIterator,
    I::Item: ToString,
{
    fn from(servers: I) -> Self {
        let servers = servers.into_iter();
        Self(Source::Listed(servers.map(|a| a.to_string()).collect()))
    }
}

/// The settings of a [`Cluster`], from [`Cluster::builder`]; ends in
/// [`connect`](Self::connect).
#[must_use = "a builder connects to nothing until `connect`"]
pub struct Builder {
    servers: Source,
    settings: Settings,
}

struct Settings {
    open: Box<Open>,
    failover: Option<Failover>,
    zone: Option<String>,
    compress_above: usize,
}

impl Builder {
    /// Read from the servers of `zone`, and wait for them when writing.
    /// Without this it is what the environment variable `OXICACHE_ZONE` says,
    /// and if that is not set or no server is in that zone, the zone that has
    /// answered fastest so far.
    pub fn zone(mut self, zone: impl Into<String>) -> Self {
        self.settings.zone = Some(zone.into());
        self
    }

    /// What to do with a server that cannot be reached, instead of the
    /// default [`Failover`]. `None` keeps every server in the ring however
    /// it behaves: a key then always goes to its own server and a failure
    /// is the call's error, never a move. (With a [`Dns`] every connection
    /// failure then looks the name up again.)
    pub fn failover(mut self, policy: impl Into<Option<Failover>>) -> Self {
        self.settings.failover = policy.into();
        self
    }

    /// Store values whose MessagePack is longer than `bytes` LZ4-compressed,
    /// if that makes them smaller; without this, none are. Reading needs no
    /// setting: every client decompresses what it finds compressed, so
    /// clients may differ in their thresholds. The exception is the
    /// TypeScript client over HTTP, which cannot: it logs an error and takes
    /// the value for a miss.
    pub fn compress_above(mut self, bytes: usize) -> Self {
        self.settings.compress_above = bytes;
        self
    }

    /// Connect to the servers: to a list as [`Cluster::connect`] does, to
    /// what a [`Dns`] answers as [`Cluster::discover`] does.
    pub async fn connect(self) -> Result<Cluster> {
        let settings = self.settings;
        let (servers, dns) = match self.servers {
            Source::Listed(servers) => (listed(&servers)?, None),
            Source::Dns(mut dns) => {
                let answer = dns.lookup().await?;
                (answer.servers.clone(), Some((dns, answer)))
            }
        };
        let cluster = settings.unopened(&servers);
        cluster.open().await?;
        let inner = &cluster.inner;
        let retry = settings.failover.unwrap_or_default().retry;
        tokio::spawn(keep(
            Arc::downgrade(inner),
            inner.news.clone(),
            retry.clamp(RETRY_MIN, RETRY_MAX),
        ));
        if let Some((dns, answer)) = dns {
            tokio::spawn(watch(
                Arc::downgrade(inner),
                inner.wake.clone(),
                dns,
                settings.open,
                answer,
            ));
        }
        Ok(cluster)
    }
}

impl Settings {
    /// The cluster of `servers`, at least one, with nothing connected yet.
    fn unopened(&self, servers: &[Addr]) -> Cluster {
        let news = Arc::default();
        let nodes = servers
            .iter()
            .map(|addr| node(&*self.open, addr, &news, None));
        let from_env = || std::env::var("OXICACHE_ZONE").ok();
        let zone = self.zone.clone().or_else(from_env);
        let inner = Arc::new(Inner {
            view: RwLock::new(Arc::new(View::new(nodes.collect(), Vec::new()))),
            refused: Mutex::default(),
            failover: self.failover,
            zone: zone.filter(|z| !z.is_empty()).map(Into::into),
            compress_above: self.compress_above,
            epoch: Instant::now(),
            wake: Arc::default(),
            news,
            behind: watch::Sender::new(Tickets::default()),
            filling: Filling::default(),
            turns: Turns::default(),
        });
        Cluster { inner }
    }
}

/// The addresses of a list, each once, in the order given.
fn listed(servers: &[String]) -> Result<Vec<Addr>> {
    let invalid = |e: String| Error::Io(std::io::Error::new(ErrorKind::InvalidInput, e));
    let mut addrs = Vec::with_capacity(servers.len());
    for server in servers {
        let addr = Addr::parse(server).ok_or_else(|| {
            invalid(format!(
                "cluster server {server:?}: not a host:port or a path"
            ))
        })?;
        if !addrs.contains(&addr) {
            addrs.push(addr);
        }
    }
    if addrs.is_empty() {
        return Err(invalid("a cluster needs at least one server".into()));
    }
    Ok(addrs)
}

impl Cluster {
    /// A cluster with settings of its own. `servers` is a list as
    /// [`connect`](Self::connect) takes, or a [`Dns`] as
    /// [`discover`](Self::discover) does. `open` says how to connect to each
    /// of them, given its host (IPv6 without brackets) and port, so
    /// that each can have its own token or TLS; the rest are the builder's
    /// methods. It is asked again for a server that DNS adds.
    ///
    /// ```ignore
    /// let tls = Tls::trusting(Path::new("ca.pem"))?;
    /// let c = Cluster::builder(
    ///     ["127.0.0.1:4433", "cache.example.com:4433"],
    ///     move |host, _port| match host {
    ///         "127.0.0.1" => Tcp::new("s3cret"),
    ///         _ => Tcp::new("s3cret").tls(tls.clone()),
    ///     },
    /// )
    /// .zone("eu-1a")
    /// .compress_above(4096)
    /// .connect()
    /// .await?;
    /// ```
    pub fn builder(
        servers: impl Into<Servers>,
        open: impl Fn(&str, u16) -> Tcp + Send + Sync + 'static,
    ) -> Builder {
        Builder {
            servers: servers.into().0,
            settings: Settings {
                open: Box::new(open),
                failover: Some(Failover::default()),
                zone: None,
                compress_above: lz4::OFF,
            },
        }
    }

    /// The builder for servers that differ in nothing.
    fn alike(servers: impl Into<Servers>, token: impl AsRef<[u8]>) -> Builder {
        let tcp = Tcp::new(token);
        Self::builder(servers, move |_, _| tcp.clone())
    }

    /// Connect to every server and authenticate with `token`. The others are
    /// not held up for longer than 2 s by one that is down or late: it counts
    /// as failed, and joins when it answers. But a refused token (or a server
    /// that does not speak the protocol) fails here, and so does having no
    /// server up at all, after 10 s at most.
    ///
    /// An address that is not `host:port`, or no server at all, is an
    /// [`Error::Io`] of kind `InvalidInput`, before anything is connected.
    pub async fn connect(
        servers: impl IntoIterator<Item = impl ToString>,
        token: impl AsRef<[u8]>,
    ) -> Result<Self> {
        Self::alike(servers, token).connect().await
    }

    /// Connect to the servers at the addresses `dns` finds, as [`connect`](Self::connect)
    /// does to a list, and follow it: the name is looked up again on a
    /// timer, and at once (but at most every 5 s) when a server is dropped,
    /// and the ring is replaced when the servers changed. Calls under way
    /// finish on the server they went to, and servers that stay keep their
    /// connection.
    ///
    /// A first lookup that fails or finds nothing is an [`Error::Io`]; one
    /// that does so later changes nothing (the `tracing` feature logs it).
    /// See [`Dns`] for what an answer does change.
    ///
    /// Clients look up at different moments, and one that was running keeps
    /// a server that left for a few answers more. So for up to a refresh
    /// interval after a server joined, and [`Dns::remove_after`] of them
    /// after one left, they can disagree on which server owns some keys: a delete
    /// by one may miss the value another has just stored, and a lease does
    /// not hold across the two. Give entries a TTL that bounds how stale
    /// they may get, as for [`Failover`].
    ///
    /// ```ignore
    /// let c = Cluster::discover(
    ///     Dns::srv("_oxicache._tcp.cache.prod.svc.cluster.local"),
    ///     "s3cret",
    /// ).await?;
    /// ```
    pub async fn discover(dns: Dns, token: impl AsRef<[u8]>) -> Result<Self> {
        Self::alike(dns, token).connect().await
    }

    pub(crate) fn compress_above(&self) -> usize {
        self.inner.compress_above
    }

    /// How many times a connection to a server has been re-established.
    #[doc(hidden)]
    pub fn reconnects(&self) -> u64 {
        let view = self.inner.view();
        view.nodes.iter().map(|n| n.client.reconnects()).sum()
    }

    /// Connect every server at once, and find out who they are. One that is
    /// not up by then starts out of the ring rather than costing the first keys
    /// that hash to it a timeout.
    async fn open(&self) -> Result<()> {
        let inner = &self.inner;
        let view = inner.view();
        let mut tasks = JoinSet::new();
        for (i, node) in view.nodes.iter().enumerate() {
            let node = node.clone();
            tasks.spawn(async move {
                let result = node.client.ping().await;
                if result.is_ok() {
                    // Also when nobody waits for it any more.
                    node.answered();
                }
                (i, result)
            });
        }
        let start = Instant::now();
        let mut first: Option<Error> = None;
        let mut waiting: BTreeSet<_> = (0..view.nodes.len()).collect();
        let mut up = 0;
        while !waiting.is_empty() {
            let until = start + if up > 0 { JOIN_TIMEOUT } else { OPEN_TIMEOUT };
            let Ok(Some(result)) = tokio::time::timeout_at(until, tasks.join_next()).await else {
                break;
            };
            let (i, result) = joined(result)?;
            waiting.remove(&i);
            match result {
                Ok(()) => up += 1,
                // A token this server refuses is not weather: the cluster
                // is misconfigured.
                Err(e) if matches!(e, Error::Status { .. } | Error::InvalidStatus(_)) => {
                    return Err(e);
                }
                Err(e) => {
                    view.nodes[i].start_down(inner.failover, inner.now());
                    first.get_or_insert(e);
                }
            }
        }
        if up == 0 {
            // Nothing to spread keys over is not a cluster; the caller hears
            // why rather than getting one that fails every call.
            return Err(first.unwrap_or_else(|| {
                Error::Io(std::io::Error::new(
                    ErrorKind::TimedOut,
                    format!("no server answered in {OPEN_TIMEOUT:?}"),
                ))
            }));
        }
        for i in waiting {
            view.nodes[i].start_down(inner.failover, inner.now());
        }
        // One may have answered just then.
        while let Some(result) = tasks.try_join_next() {
            if let Ok((i, Ok(()))) = joined(result) {
                view.nodes[i].answered();
            }
        }
        // They go on, and are news when they answer.
        tasks.detach_all();
        inner.settle().await;
        if inner.with_view(|v| v.seats.is_empty()) {
            let refused = inner.refused.lock().await;
            let why: Vec<_> = refused.values().cloned().collect();
            return Err(Error::Identity(why.join("; ")));
        }
        Ok(())
    }

    /// Which server `key` is read from right now, by name: the one that has it
    /// in the client's own zone, or the one that took it over while that
    /// server is out of the ring. [`node_in`](Self::node_in) tells of the
    /// other zones.
    pub fn node_for(&self, key: impl AsRef<[u8]>) -> String {
        let inner = &self.inner;
        let view = inner.view();
        let zone = view.zones.get(inner.own(&view));
        let seat = zone.and_then(|z| inner.seat(z, key.as_ref(), &|| inner.now()));
        seat.map_or_else(String::new, |(_, seat, _)| seat.name.to_string())
    }

    /// Which server of `zone` has `key` right now, by name, as
    /// [`node_for`](Self::node_for) tells for the client's own; `None` if there
    /// is no such zone.
    pub fn node_in(&self, zone: &str, key: impl AsRef<[u8]>) -> Option<String> {
        let inner = &self.inner;
        let view = inner.view();
        let zone = view.zones.iter().find(|z| &*z.name == zone)?;
        let (_, seat, _) = inner.seat(zone, key.as_ref(), &|| inner.now())?;
        Some(seat.name.to_string())
    }

    /// The zones there are, by name; the first is the home zone.
    pub fn zones(&self) -> Vec<String> {
        let view = self.inner.view();
        view.zones.iter().map(|z| z.name.to_string()).collect()
    }

    /// The servers in a ring right now, by name, in the order their addresses
    /// were given (or found by [`discover`](Self::discover)); the ones dropped
    /// after failing are missing until they are retried.
    pub fn live(&self) -> Vec<String> {
        let now = self.inner.now();
        self.inner
            .view()
            .seats
            .iter()
            .filter(|s| s.node.is_up(|| now))
            .map(|s| s.name.to_string())
            .collect()
    }

    /// One request whose body is `key`.
    async fn on_key<T: Reply>(&self, op: Op, key: &[u8]) -> Result<T> {
        self.send(key, op, Body::copy(key), Via::Key, T::reply)
            .await
    }

    /// A GET of `key`, decoded as `V`: awaited, the value under `key`,
    /// `None` if there is none. [`Get::lease`] asks for a lease on a miss.
    pub fn get<V: DeserializeOwned>(&self, key: impl AsRef<[u8]>) -> Get<'_, V> {
        Get::new(self, key.as_ref())
    }

    /// A SET of `value` under `key`: awaited, it replaces what was there,
    /// with no expiry unless [`Set::ex`] gives it one (and [`Set::early`]
    /// an early refresh window); with [`Set::lease`] it stores only while
    /// that lease holds.
    ///
    /// ```ignore
    /// c.set("session:9", &token).ex(Duration::from_secs(1800)).await?;
    /// ```
    pub fn set<K: AsRef<[u8]>, V: Serialize>(&self, key: K, value: V) -> Set<'_, K, V> {
        Set::new(self, key, value)
    }

    /// Remove `key` from every zone; whether there was anything to remove in
    /// any. Waits for all that are up, and fails if one of them does not
    /// confirm it: the value may still be there.
    pub async fn del(&self, key: impl AsRef<[u8]>) -> Result<bool> {
        self.on_key(Op::Del, key.as_ref()).await
    }

    /// Remove `key` and return the value it held, decoded as `V`; `None` if
    /// there was none. Read and removal are one step on the server, so of
    /// several callers racing for a key exactly one gets its value. The key
    /// is gone even if the value does not decode as `V`.
    pub async fn getdel<V: DeserializeOwned>(&self, key: impl AsRef<[u8]>) -> Result<Option<V>> {
        self.on_key(Op::GetDel, key.as_ref()).await
    }

    /// Give `key` a TTL of `ttl` from now, keeping its value: whether `key`
    /// is cached. memcached's `touch`: only the expiry changes, not the
    /// value, an early refresh window it was set with, or a lease on it.
    /// An expired key is not cached, and stays expired.
    pub async fn expire(&self, key: impl AsRef<[u8]>, ttl: Duration) -> Result<bool> {
        let key = key.as_ref();
        let body = wire::encode_expire(key, ttl_ms(ttl)).into();
        self.send(key, Op::Expire, body, Via::Key, bool::reply)
            .await
    }

    /// Take the TTL off `key`, keeping its value: whether `key` is cached.
    pub async fn persist(&self, key: impl AsRef<[u8]>) -> Result<bool> {
        self.on_key(Op::Persist, key.as_ref()).await
    }

    /// When `key` expires: `None` if it is not cached.
    pub async fn ttl(&self, key: impl AsRef<[u8]>) -> Result<Option<Expiry>> {
        self.on_key(Op::Ttl, key.as_ref()).await
    }

    /// Add `delta` to the integer under `key`:
    /// awaited, the sum. A missing key counts as 0; [`Incr::ex`] gives the
    /// counter made for it a TTL. One step on the server, so no increment is
    /// lost to another's.
    ///
    /// A counter is an ordinary value: [`get`](Self::get) reads it, and a
    /// [`set`](Self::set) of an integer starts it. Any other value, and a sum
    /// past `i64`, is refused with [`Error::Status`] and left as it was. A
    /// counter can be evicted as any key can, and then starts from 0. Not
    /// re-issued if the connection is lost after it was sent, as it may have
    /// been added.
    ///
    /// ```ignore
    /// let views = c.incr("views:7", 1).await?;
    /// let today = c.incr("logins:7", 1).ex(Duration::from_secs(86_400)).await?;
    /// ```
    pub fn incr(&self, key: impl AsRef<[u8]>, delta: i64) -> Incr<'_> {
        Incr::new(self, Op::Incr, key.as_ref(), delta)
    }

    /// Subtract `delta` from the integer under `key`: awaited, the
    /// difference. [`incr`](Self::incr) downwards, in all else the same; it
    /// goes below 0.
    ///
    /// ```ignore
    /// let left = c.decr("seats:7", 1).await?;
    /// ```
    pub fn decr(&self, key: impl AsRef<[u8]>, delta: i64) -> Incr<'_> {
        Incr::new(self, Op::Decr, key.as_ref(), delta)
    }

    /// Take a token from every one of `buckets` (up to 16), or from none if
    /// one of them is empty: a rate limit. Awaited, it answers
    /// [`Tokens`](crate::Tokens).
    ///
    /// A bucket no one has taken from yet is full, and one is made by the
    /// first take; it goes by itself once it is full again. The server keeps
    /// its level alone, not its limits, so every caller of a key should
    /// bring the same ones. The look and the take are one step on the
    /// server, so of callers racing for a last token exactly one gets it.
    ///
    /// With several buckets in a zone of several servers, give a
    /// [`route`](TakeTokens::route). Not re-issued if the connection is lost
    /// after it was sent, as it may have taken its tokens.
    ///
    /// ```no_run
    /// # use std::time::Duration;
    /// # use oxicache_client::{Bucket, Cluster, Tokens};
    /// # async fn f(c: Cluster, user: u64, ip: &str) -> oxicache_client::Result<()> {
    /// let minute = Duration::from_secs(60);
    /// let user = format!("invite:user:{user}");
    /// let ip = format!("invite:ip:{ip}");
    /// // 10 at once and then one a minute for a user, 30 at once for an address
    /// let buckets = [Bucket::new(&user, 10, minute), Bucket::new(&ip, 30, minute)];
    /// if let Tokens::Refused { retry_after, .. } = c.take_tokens(&buckets).await? {
    ///     println!("too many requests: again in {retry_after:?}");
    /// }
    /// # Ok(()) }
    /// ```
    pub fn take_tokens<'a>(&'a self, buckets: &'a [Bucket<'a>]) -> TakeTokens<'a> {
        TakeTokens::new(self, buckets)
    }

    /// How many servers the home zone has, dropped ones included.
    pub(crate) fn home_servers(&self) -> usize {
        let home = |v: &Arc<View>| v.zones.first().map_or(0, |z| z.seats.len());
        self.inner.with_view(home)
    }

    /// Round-trip an empty request to every server, dropped ones included:
    /// the way to find out a server is back before its retry is due. Waits
    /// for every server; the first failure to come back is the error.
    pub async fn ping(&self) -> Result<()> {
        let inner = &self.inner;
        let view = inner.view();
        let mut tasks = JoinSet::new();
        for (i, node) in view.nodes.iter().enumerate() {
            let client = node.client.clone();
            tasks.spawn(async move { (i, client.ping().await) });
        }
        let mut first = None;
        while let Some(joined_result) = tasks.join_next().await {
            let (i, result) = joined(joined_result)?;
            inner.note(&view.nodes[i], &result);
            if let Err(e) = result {
                first.get_or_insert(e);
            }
        }
        // One of them may be another than it was, or have answered at last.
        inner.settle().await;
        first.map_or(Ok(()), Err)
    }
}

impl std::fmt::Debug for Cluster {
    /// The servers, each with its zone and the shape it is in: `cache-0 (a)
    /// up`, or `down` for one the failure policy has dropped from the ring.
    /// One without a place there goes by its address, and is `down` or
    /// `spare`.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let now = self.inner.now();
        let view = self.inner.view();
        let shown = view.nodes.iter().map(|node| {
            let up = node.is_up(|| now);
            let seat = view.seats.iter().find(|s| Arc::ptr_eq(&s.node, node));
            match seat {
                Some(s) => format!("{} ({}) {}", s.name, s.zone, if up { "up" } else { "down" }),
                None => format!("{} {}", node.addr, if up { "spare" } else { "down" }),
            }
        });
        f.debug_list().entries(shown).finish()
    }
}

/// What a fan-out task returned. A joined task was not aborted (dropping
/// the set aborts the rest when a fan-out gives up early), so one fails to
/// return by a client panic, re-raised in the waiting caller, or as its runtime
/// is shutting down, and the connections with it.
pub(crate) fn joined<T>(result: std::result::Result<T, tokio::task::JoinError>) -> Result<T> {
    result.map_err(|e| match e.try_into_panic() {
        Ok(panic) => std::panic::resume_unwind(panic),
        Err(_) => Error::Closed,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The cluster [`Builder::connect`] makes of a list, not connected.
    fn unopened(builder: Builder) -> Result<Cluster> {
        let Source::Listed(servers) = builder.servers else {
            panic!("not a list")
        };
        Ok(builder.settings.unopened(&listed(&servers)?))
    }

    /// The same, of servers that said they are these: a name, a zone and an
    /// instance each.
    async fn known(builder: Builder, who: &[(&str, &str, u64)]) -> Cluster {
        let c = unopened(builder).unwrap();
        for (node, &(name, zone, instance)) in c.inner.view().nodes.iter().zip(who) {
            node.client.identify(name, zone, instance);
        }
        c.inner.settle().await;
        c
    }

    /// What each server is asked for: its own host and port, once however
    /// often it is listed.
    #[test]
    fn every_server_is_connected_to_its_own_way() {
        let asked = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = asked.clone();
        let servers = ["10.0.0.1:1", "[2001:db8::1]:2", "cache-a:3", "10.0.0.1:1"];
        let builder = Cluster::builder(servers, move |host, port| {
            seen.lock().unwrap().push(format!("{host} {port}"));
            Tcp::new("t")
        });
        unopened(builder).unwrap();
        let asked = asked.lock().unwrap();
        assert_eq!(*asked, ["10.0.0.1 1", "2001:db8::1 2", "cache-a 3"]);
    }

    /// The name places the keys, the address only says where to connect.
    #[tokio::test]
    async fn a_server_keeps_its_keys_at_any_address() {
        let c = |servers: [&str; 2]| Cluster::alike(servers, "t");
        let (one, two) = (("Cache-0", "a", 1), ("cache/1", "a", 2));
        let a = known(c(["10.0.0.1:4433", "10.0.0.2:4433"]), &[one, two]).await;
        let b = known(c(["b.example:443", "a.example:80"]), &[two, one]).await;
        assert_eq!(a.live(), ["Cache-0", "cache/1"]);
        assert_eq!(b.live(), ["cache/1", "Cache-0"]);
        for i in 0..1000 {
            let key = format!("key:{i}");
            assert_eq!(a.node_for(&key), b.node_for(&key), "{key}");
        }
    }

    #[test]
    fn a_bad_address_or_none_at_all_is_an_error() {
        let c = |servers: &[&str]| unopened(Cluster::alike(servers, "t"));
        let bad = [
            "cache-a",
            "::1:4433",
            "[cache-a]:4433",
            "cache-a:65536",
            ":4433",
        ];
        let lists = bad.map(|bad| vec![bad, "b:1"]);
        for list in lists.into_iter().chain([vec![]]) {
            assert!(
                matches!(c(&list), Err(Error::Io(e)) if e.kind() == ErrorKind::InvalidInput),
                "{list:?}"
            );
        }
    }

    /// Each zone has a ring of its own over all the keys, the home zone is
    /// the first by name, and the own zone the one that was asked for.
    #[tokio::test]
    async fn zones_are_sorted_by_name_and_each_has_every_key() {
        let servers = ["x:1", "x:2", "x:3", "x:4"];
        let who = [("1", "b", 1), ("2", "a", 2), ("3", "b", 3), ("4", "c", 4)];
        let c = known(Cluster::alike(servers, "t").zone("b"), &who).await;
        assert_eq!(c.zones(), ["a", "b", "c"]);
        assert_eq!(c.home_servers(), 1);
        for i in 0..100 {
            let key = format!("key:{i}");
            assert_eq!(c.node_in("a", &key).as_deref(), Some("2"));
            assert_eq!(c.node_in("c", &key).as_deref(), Some("4"));
            assert!(["1", "3"].contains(&&*c.node_for(&key)));
            assert_eq!(c.node_in("b", &key), Some(c.node_for(&key)));
        }
        assert_eq!(c.node_in("d", "k"), None);

        let policy = Failover::default();
        let view = c.inner.view();
        let own = || (c.inner.own(&view), c.inner.other(&view, c.inner.own(&view)));
        let drop_out = |at: usize| view.nodes[at].drop_out(policy, c.inner.now());
        assert_eq!(own(), (1, Some(0)));
        drop_out(1);
        assert_eq!(own(), (1, Some(2)), "home is down: the next by name");
        drop_out(0);
        assert_eq!(own(), (1, Some(2)), "a server of the own zone is left");
        drop_out(2);
        assert_eq!(own(), (2, None), "only c is");
        drop_out(3);
        assert_eq!(own(), (1, None), "nothing is");
    }

    /// With no zone given it is the one that answered fastest so far, of those
    /// that are up; the home zone before any did.
    #[tokio::test]
    async fn the_own_zone_is_the_fastest_if_none_is_given() {
        let who = [("1", "b", 1), ("2", "a", 2), ("3", "c", 3)];
        for given in ["", "nowhere"] {
            let c = Cluster::alike(["x:1", "x:2", "x:3"], "t").zone(given);
            let c = known(c, &who).await;
            let view = c.inner.view();
            let took = |at: usize, us| view.nodes[at].client.took(Duration::from_micros(us));
            assert_eq!(c.node_for("k"), "2");
            took(1, 300);
            took(2, 200);
            assert_eq!(c.node_for("k"), "3");
            took(0, 100);
            took(0, 900);
            assert_eq!(c.node_for("k"), "1");
            view.nodes[0].drop_out(Failover::default(), c.inner.now());
            assert_eq!(c.node_for("k"), "3");
        }
    }

    /// One server under two addresses is used once: under the one it had, or
    /// the other while that is down.
    #[tokio::test]
    async fn one_server_at_two_addresses_is_one() {
        let who = [("1", "a", 7), ("1", "a", 7), ("2", "a", 8)];
        let c = known(Cluster::alike(["x:1", "x:2", "x:3"], "t"), &who).await;
        let used = || {
            let seats = &c.inner.view().seats;
            seats
                .iter()
                .map(|s| s.node.addr.to_string())
                .collect::<Vec<_>>()
        };
        assert_eq!(used(), ["x:1", "x:3"]);
        assert_eq!(format!("{c:?}"), r#"["1 (a) up", "x:2 spare", "2 (a) up"]"#);
        let first = c.inner.view().nodes[0].clone();
        first.drop_out(Failover::default(), c.inner.now());
        c.inner.settle().await;
        assert_eq!(used(), ["x:2", "x:3"]);
        first.answered();
        c.inner.settle().await;
        assert_eq!(used(), ["x:2", "x:3"], "it stays where it is");
    }

    /// Socket addresses are parsed once; host names are kept to be looked
    /// up.
    #[test]
    fn servers_connect_where_they_say() {
        assert!(matches!(
            Addr::parse("[2001:db8::1]:4433"),
            Some(Addr::Ip(a)) if a == "[2001:db8::1]:4433".parse().unwrap()
        ));
        assert!(
            matches!(Addr::parse("cache-a:4433"), Some(Addr::Name(n)) if &*n == "cache-a:4433")
        );
        #[cfg(unix)]
        assert!(matches!(Addr::parse("/run/a:1"), Some(Addr::Unix(p)) if &*p == "/run/a:1"));
    }

    /// A cluster routes by its servers' names, so it lands every key of
    /// `testdata/ring.tsv` where the fixture (and so the TypeScript client)
    /// says, with and without a server down.
    #[tokio::test]
    async fn a_cluster_routes_as_the_shared_fixture_says() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata/ring.tsv");
        let fixture = std::fs::read_to_string(path).unwrap();
        let rows: Vec<Vec<&str>> = fixture
            .lines()
            .filter(|l| !l.is_empty() && !l.starts_with('#'))
            .map(|l| l.split('\t').collect())
            .collect();
        let field = |tag: &str| -> Vec<&[&str]> {
            rows.iter()
                .filter(|r| r[0] == tag)
                .map(|r| &r[1..])
                .collect()
        };
        let nodes: Vec<&str> = field("node").iter().map(|r| r[0]).collect();
        let policy = Failover {
            failures: NonZeroU32::new(1).unwrap(),
            retry: Duration::from_secs(3600),
        };
        let c = {
            let servers = (1..=nodes.len()).map(|port| format!("a:{port}"));
            let who: Vec<_> = nodes.iter().zip(1..).map(|(n, i)| (*n, "a", i)).collect();
            known(Cluster::alike(servers, "t").failover(policy), &who).await
        };
        assert_eq!(c.live(), nodes, "in order");
        let routes = field("route");
        assert!(!routes.is_empty());
        for r in &routes {
            assert_eq!(c.node_for(r[0]), r[1], "{}", r[0]);
        }
        let down = field("down")[0][0];
        let i = nodes.iter().position(|n| *n == down).unwrap();
        c.inner.view().nodes[i].drop_out(policy, c.inner.now());
        for r in field("route-down") {
            assert_eq!(c.node_for(r[0]), r[1], "{} with {down} down", r[0]);
        }
    }

    /// Callers spawn these; a `!Sync` local held across an await would
    /// break that without failing anything else.
    #[allow(dead_code)]
    fn futures_are_send(c: &Cluster, b: crate::Batch) {
        fn send<T: Send>(_: T) {}
        send(c.batch(b));
        send(c.get::<u64>(b"k"));
        send(c.set(b"k", 1u64));
    }

    fn node() -> Arc<Node> {
        let addr = Addr::parse("127.0.0.1:1").unwrap();
        super::node(&|_, _| Tcp::new(""), &addr, &Arc::default(), None)
    }

    /// A request refused before it is sent asked the server nothing, so it
    /// is not the answer that puts a dropped server back in the ring.
    #[tokio::test]
    async fn a_request_too_large_to_send_is_not_an_answer() {
        let policy = Failover::default();
        let c = Cluster::alike(["127.0.0.1:1"], "t").failover(policy);
        let c = known(c, &[("a", "a", 1)]).await;
        c.inner.view().nodes[0].drop_out(policy, c.inner.now());
        let key = vec![0; wire::MAX_FRAME + 1];
        let refused = c.del(&key).await;
        assert!(matches!(refused, Err(Error::RequestTooLarge(_))));
        assert!(c.live().is_empty(), "still dropped");
    }

    /// A limit past what the count holds is the most it holds, not a
    /// count that never gets there.
    #[test]
    fn a_limit_past_the_count_s_range_still_drops() {
        let policy = Failover {
            failures: NonZeroU32::new(70_000).unwrap(),
            retry: Duration::from_secs(30),
        };
        let n = node();
        n.health.store(health(FAILURES_MAX - 2, 0), Relaxed);
        n.failed(Some(policy), 1);
        assert!(n.is_up(|| 1), "one short of the limit");
        n.failed(Some(policy), 1);
        assert!(!n.is_up(|| 1), "at the count's limit");
        n.drop_out(policy, 1);
        assert_eq!(failures(n.health.load(Relaxed)), FAILURES_MAX);
    }
}
