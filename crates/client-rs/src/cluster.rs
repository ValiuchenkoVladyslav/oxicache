//! A cluster of independent servers, the way memcached clients use them: the
//! client picks the server for every key by consistent hashing (the ring in
//! `src/ring.rs`), and the servers know nothing of each other.
//!
//! The servers of a zone split the keys, and every zone holds them all. A client
//! uses one zone at a time: its own, its *home*, while that is up. Here is which
//! one that is ([`Inner::steer`]); who the servers of a zone are is in
//! `src/zone.rs`, which of them are up in `src/node.rs`, and what becomes of a
//! request in `src/route.rs`.

use std::io::ErrorKind;
use std::sync::atomic::{AtomicUsize, Ordering::Acquire, Ordering::Release};
use std::sync::{Arc, Weak};
use std::time::Duration;

use oxicache_wire::{self as wire, Op};
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::sync::Notify;
use tokio::task::JoinSet;
use tokio::time::Instant;

use crate::cmd::{Bucket, Incr, TakeTokens};
use crate::dns::Dns;
use crate::node::{Failover, Node, unreachable};
use crate::zone::{
    Common, JOIN_TIMEOUT, Open, Seat, Servers, View, Zone, Zones, invalid, is_there, joined,
};
use crate::{Body, Error, Expiry, Get, LONGEST, Reply, Result, Runtime, Set, Tcp, lz4, ttl_ms};

/// How long a cluster of which no server answers takes to say so, unless they
/// all fail before.
const OPEN_TIMEOUT: Duration = Duration::from_secs(10);
/// How long the servers of a zone that calls wait to turn to may take to answer
/// once enough of them have: whoever is later joins when it answers.
const GRACE: Duration = Duration::from_millis(250);
/// The shortest wait between two pings, for a policy that has none.
const RETRY_MIN: Duration = Duration::from_millis(100);

/// [`Inner::state`]: the place of the zone in use, and these.
///
/// The zone in use has gone down, and calls wait for the client to find another.
const TURNING: usize = 1 << (usize::BITS - 1);
/// No zone is up.
const OUT: usize = 1 << (usize::BITS - 2);

pub(crate) struct Inner {
    /// In the order they are turned to.
    pub(crate) zones: Box<[Arc<Zone>]>,
    /// The place of the zone to be in while it is up.
    home: usize,
    /// The place of the zone in use, with [`TURNING`] and [`OUT`]. Set by
    /// [`steer`](Self::steer), but for `TURNING`.
    state: AtomicUsize,
    /// Told when `TURNING` ends.
    turned: Notify,
    common: Arc<Common>,
    /// The longest encoded value stored as it is; [`lz4::OFF`] for any.
    pub(crate) compress_above: usize,
}

impl Inner {
    /// The zone in use.
    pub(crate) fn zone(&self) -> &Arc<Zone> {
        &self.zones[self.at()]
    }

    pub(crate) fn at(&self) -> usize {
        self.state.load(Acquire) & !(TURNING | OUT)
    }

    /// Its place, and its servers.
    pub(crate) fn view(&self) -> (usize, Arc<View>) {
        loop {
            let at = self.at();
            let view = self.zones[at].view();
            // A zone is let go of after the client has left it.
            if at == self.at() {
                return (at, view);
            }
        }
    }

    /// Where what is to go on without its caller does.
    pub(crate) fn runtime(&self) -> &Runtime {
        &self.common.runtime
    }

    /// The server that has `key` right now: its own one, or if that is down the
    /// next on the ring that is not. If all are, its own, as trying that is what
    /// finds out it is back. `None` if the client is about to change zones, if no
    /// zone is up, or if nobody has said who they are.
    #[inline]
    pub(crate) fn seat(&self, key: &[u8]) -> Option<Arc<Seat>> {
        if self.is_turning() || self.is_out() {
            return None;
        }
        let seat = loop {
            let at = self.at();
            let seat = self.zones[at]
                .with_view(|view| self.seat_in(view, key).map(|(_, seat)| seat.clone()));
            // None if the client has just left that zone, too.
            if seat.is_some() || at == self.at() {
                break seat?;
            }
        };
        // It is one that is down only if they all are.
        (seat.node.is_up() || !self.leave(seat.node.zone)).then_some(seat)
    }

    /// The same of the servers in `view`, whatever the client is about to do.
    pub(crate) fn seat_in<'a>(&self, view: &'a View, key: &[u8]) -> Option<(usize, &'a Arc<Seat>)> {
        loop {
            let (at, seat) = view.locate(key, |seat| seat.node.is_up())?;
            if !seat.node.unreported() {
                return Some((at, seat));
            }
            // Dropped just now: the key may have moved.
            self.dropped(&seat.node);
        }
    }

    /// [`seat`](Self::seat), once the client is in a zone that is up.
    pub(crate) async fn find(&self, key: &[u8]) -> Result<Arc<Seat>> {
        // It may go down again just then, but not time after time.
        for _ in 0..=self.zones.len() {
            self.turned().await;
            if let Some(seat) = self.seat(key) {
                return Ok(seat);
            }
            if !self.is_turning() {
                break;
            }
        }
        Err(self.no_seat().await)
    }

    /// Why there is no server for a key.
    pub(crate) async fn no_seat(&self) -> Error {
        self.zone().refused().await.unwrap_or(Error::NoZone)
    }

    /// Whether calls are to fail, as too few servers are up in every zone. If it
    /// takes only one for a zone to be up they are tried all the same: one that is
    /// answered is what finds out soonest that a server is back.
    pub(crate) fn is_out(&self) -> bool {
        self.state.load(Acquire) & OUT != 0 && self.common.min_up() > 1
    }

    fn is_turning(&self) -> bool {
        self.state.load(Acquire) & TURNING != 0
    }

    /// Wait until the client is not about to change zones.
    pub(crate) async fn turned(&self) {
        let turned = async {
            loop {
                let mut turned = std::pin::pin!(self.turned.notified());
                turned.as_mut().enable();
                if !self.is_leaving(self.at()) {
                    return;
                }
                turned.await;
            }
        };
        // [`keep`] sees to it, unless the runtime it is on has ended.
        let longest = (JOIN_TIMEOUT * 2).saturating_mul(self.zones.len() as u32);
        let _ = tokio::time::timeout(longest, turned).await;
    }

    /// A server was dropped: DNS may know where it is now, another address of the
    /// same server may do, and if the zone in use is down by it, so may another
    /// zone.
    fn dropped(&self, node: &Node) {
        self.zones[node.zone].look_again();
        self.leave(node.zone);
        self.common.news.notify_one();
    }

    /// Have the client look for another zone if `at` is the one in use and is down.
    /// Whether it is about to.
    ///
    /// Whoever finds a zone down does this, and not only who drops its last server:
    /// between that and this others see the server down already, and are to wait for
    /// the next zone like everybody else.
    fn leave(&self, at: usize) -> bool {
        if !self.can_leave() || self.zones[at].is_up() {
            return false;
        }
        // Not if another round is due only later.
        let turning = self
            .state
            .compare_exchange(at, at | TURNING, Release, Acquire);
        match turning {
            Ok(_) => {
                self.common.news.notify_one();
                true
            }
            Err(state) => state & TURNING != 0,
        }
    }

    /// Whether there is another zone to go to when the one in use is down.
    pub(crate) fn can_leave(&self) -> bool {
        self.zones.len() > 1 && self.common.failover.is_some()
    }

    /// Whether the client is not in zone `at`, or is about to leave it.
    pub(crate) fn is_leaving(&self, at: usize) -> bool {
        self.at() != at || self.is_turning() || self.leave(at)
    }

    /// Feed one call's outcome to the failure policy.
    pub(crate) fn note<T>(&self, node: &Node, result: &Result<T>) {
        match result {
            Err(e) if unreachable(e) => {
                if node.failed(e) {
                    self.dropped(node);
                }
            }
            // Refused here, unsent: it says nothing about the server.
            Err(Error::RequestTooLarge(_)) => {}
            _ => {
                if node.answered() {
                    self.common.news.notify_one();
                }
            }
        }
    }

    /// Another server than before is at the address of `node`: DNS may know where
    /// that one is now.
    pub(crate) async fn moved(&self, node: &Node) {
        self.zones[node.zone].settle().await;
        self.dropped(node);
    }

    /// Use zone `to`, and leave the one in use.
    async fn go(&self, to: usize) {
        let from = self.at();
        self.set(to);
        if from == to {
            return;
        }
        #[cfg(feature = "tracing")]
        tracing::info!(
            from = self.zones[from].name(),
            to = self.zones[to].name(),
            "changed zones"
        );
        // Home is asked whether it is back.
        if from != self.home {
            self.zones[from].close().await;
        }
    }

    fn set(&self, state: usize) {
        self.state.store(state, Release);
        self.turned.notify_waiters();
    }

    /// See that the client is in the zone it is to be in:
    ///
    /// 1. While the one in use is up it stays there, unless it can go home: once
    ///    half of the servers there were up for a while.
    /// 2. When it goes down, the client goes to the first that is up: home, or
    ///    else the others in their order, wherever it was before.
    /// 3. If none is, it stays, and tries them all again when a `round` is due.
    ///
    /// Whether they were all tried in vain just now.
    async fn steer(&self, round: bool) -> bool {
        let at = self.at();
        if self.zones[at].is_up() {
            if self.state.load(Acquire) != at {
                self.set(at);
            }
            if at != self.home && self.can_go_home().await {
                self.go(self.home).await;
            }
            return false;
        }
        let was_out = self.state.load(Acquire) & OUT != 0;
        if self.common.failover.is_none() || was_out && !round {
            return false;
        }
        if !was_out && self.zones.len() > 1 {
            self.state.store(at | TURNING, Release);
        }
        for to in self.order() {
            // Not what has gone down just now.
            if to == at && !was_out {
                continue;
            }
            let zone = &self.zones[to];
            if zone.call_up(JOIN_TIMEOUT, GRACE, false).await.is_ok() {
                self.go(to).await;
                return false;
            }
            if to != self.home && to != at {
                zone.close().await;
            }
        }
        #[cfg(feature = "tracing")]
        if !was_out {
            tracing::error!("no zone is up");
        }
        self.set(at | OUT);
        // It may have come back just before, unnoticed by a call.
        if self.zones[at].is_up() {
            self.set(at);
        }
        true
    }

    /// The zones as they are turned to: home, and then the others.
    fn order(&self) -> impl Iterator<Item = usize> + use<> {
        let (zones, home) = (self.zones.len(), self.home);
        std::iter::once(home).chain((0..zones).filter(move |&at| at != home))
    }

    /// Whether half of the servers at home were up for long enough, and are.
    async fn can_go_home(&self) -> bool {
        let home = &self.zones[self.home];
        let time = self.common.failover.unwrap_or_default().home_after;
        let is_steady = || home.is_up() && home.with_view(|v| v.is_steady_for(time));
        // Asked again: the last answers may be a while ago. No call waits for it,
        // and a server that takes a while is not one that was down.
        let asked = home.call_up(JOIN_TIMEOUT, JOIN_TIMEOUT, false);
        is_steady() && asked.await.is_ok() && is_steady()
    }

    /// When [`keep`] is to ask servers that are not used whether they are there,
    /// if it is to ask all of them `next`.
    fn due(&self, next: Instant) -> Option<Instant> {
        let state = self.state.load(Acquire);
        if state & OUT != 0 {
            return Some(next);
        }
        let away = (state != self.home).then_some(next);
        let unused = self.unused(next).into_iter().map(|(due, _)| due);
        unused.chain(away).min()
    }

    /// Those of the zone in use that are not, and when each is to be asked: one
    /// that is down when it is due, and one without a place on the ring `next`, as
    /// it may have another name by now.
    fn unused(&self, next: Instant) -> Vec<(Instant, Arc<Node>)> {
        self.zone().with_view(|view| {
            let nodes = view.nodes.iter().filter_map(|node| {
                let spare = || view.seat_of(node).is_none().then_some(next);
                Some((node.due().or_else(spare)?, node.clone()))
            });
            nodes.collect()
        })
    }

    /// Give the servers of the zones in use their places anew.
    async fn settle(&self) {
        let at = self.at();
        self.zones[at].settle().await;
        if at != self.home {
            self.zones[self.home].settle().await;
        }
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        // For [`keep`] to end.
        self.common.news.notify_one();
    }
}

/// Keep the client in the zone it is to be in, and the rings at what the servers
/// say of themselves; and send a ping to those that are not used, every `retry`.
/// Ends once the cluster is gone.
async fn keep(inner: Weak<Inner>, common: Arc<Common>) {
    let retry = common.failover.unwrap_or_default().retry;
    let retry = retry.clamp(RETRY_MIN, LONGEST);
    let mut asked = Instant::now();
    let mut pings = JoinSet::new();
    loop {
        let next = asked + retry;
        let due = {
            let Some(inner) = inner.upgrade() else { return };
            inner.due(next)
        };
        let mut round = false;
        tokio::select! {
            () = tokio::time::sleep_until(due.unwrap_or(asked)), if due.is_some() && pings.is_empty() => {
                let Some(inner) = inner.upgrade() else { return };
                let now = Instant::now();
                let all = next <= now;
                if all {
                    asked = now;
                }
                round = inner.state.load(Acquire) & OUT != 0;
                if !round {
                    for (due, node) in inner.unused(next) {
                        if due <= now {
                            node.pinged();
                            pings.spawn(is_back(node));
                        }
                    }
                    if all && inner.at() != inner.home {
                        let home = inner.zones[inner.home].clone();
                        pings.spawn(async move {
                            let _ = home.call_up(JOIN_TIMEOUT, JOIN_TIMEOUT, false).await;
                            true
                        });
                    }
                    continue;
                }
            },
            Some(answer) = pings.join_next(), if !pings.is_empty() => {
                if !joined(answer).unwrap_or(false) {
                    continue;
                }
            },
            () = common.news.notified() => {},
        }
        let Some(inner) = inner.upgrade() else { return };
        inner.settle().await;
        if inner.steer(round).await {
            asked = Instant::now();
        }
    }
}

/// Whether `node`, which is not used, is there.
async fn is_back(node: Arc<Node>) -> bool {
    let is_there = is_there(&node).await;
    if is_there {
        node.answered();
    } else {
        node.drop_out();
    }
    is_there
}

/// One or more servers with the keyspace spread over them, in one or more
/// zones that each hold all of it.
///
/// Cheap to clone, shared by any number of tasks, one pipelined connection
/// per server in use.
///
/// It is given addresses ([`Servers`]), and the servers say the rest: each has
/// a name, which places its keys on the ring of its zone, and a zone. So all
/// clients agree on where a key lives however each of them reaches the servers,
/// and one that moves to another address keeps its keys.
/// [`discover`](Self::discover) takes the addresses from DNS and follows it.
///
/// ```ignore
/// let c = Cluster::connect(["10.0.0.1:4433", "cache-b:4433"], "s3cret").await?;
/// c.set("user:7", &user).await?;
/// let user = c.get::<User>("user:7").await?;
/// ```
///
/// # Zones
///
/// A client uses the servers of one zone: its *home*, and another only when
/// home is down. [`Zones`] lists them in the order they are turned to, and
/// [`Builder::home`] or the environment variable `OXICACHE_ZONE` says which one
/// is home, if that is not the first.
///
/// ```ignore
/// let zones = Zones::new()
///     .zone("eu-1a", ["10.0.1.1:4433", "10.0.1.2:4433"])
///     .zone("eu-1b", ["10.0.2.1:4433", "10.0.2.2:4433"]);
/// let c = Cluster::builder(zones, |_, _| Tcp::new("s3cret"))
///     .home("eu-1b")
///     .connect()
///     .await?;
/// ```
///
/// While the zone it uses is up a client stays there. When it goes down, the
/// client tries home first and then the others in their order until one is up,
/// and goes there; calls made meanwhile wait for that. If none is up, calls fail,
/// and all zones are tried again every [`Failover::retry`]. From another zone the
/// client returns once half of the servers at home have been up for
/// [`Failover::home_after`].
///
/// Each zone is a cache by itself: a client that changes zones finds what the
/// clients of that zone have stored, and nothing else is copied. The servers
/// tell each other what was changed, over an invalidation log: a plain
/// [`set`](Self::set), a [`del`](Self::del), a [`getdel`](Self::getdel) and an
/// [`expire`](Self::expire) that takes time away remove the key from every other
/// zone, within milliseconds as a rule. What a client stores after a miss is no
/// change, and should not do that: store it with the lease that
/// [`Get::lease`] gives. A plain `set` there has the zones delete each other's
/// good copies.
///
/// Counters, rate limits and what [`Set::if_absent`] decides, such as a lock, are
/// of the zone they were made in: a limit applies in each zone by itself. A `set`
/// or `del` of one removes it in the others.
///
/// # Failures
///
/// The [`Failover`] policy drops a server that cannot be reached or falls
/// silent ([`Tcp::silence`]). Its keys move on to the next server of the zone,
/// where they start cold, and back once it answers a ping.
///
/// An update (`set`, `del`, `getdel`, `expire`) whose answer was lost may have
/// been made without the other servers hearing of it. The client then sends a
/// `del` of the key to the next server, which tells them all. A `del` answers what
/// that one said; the others fail as before, with the key gone. If no server
/// could be reached, it is not: repeat an update that failed.
///
/// A [`batch`](Self::batch) loses what a server that failed has of it, and no more:
/// each of those items has the error in its slot, updates too, and the call fails
/// only if no server answered.
///
/// A server that gives no name and zone is refused, and so is one that says it
/// is in another zone than it is listed in, and two that go by one name: none of
/// them is used until that changes. (One server given under two addresses is
/// fine; one of them is used.)
#[derive(Clone)]
pub struct Cluster {
    pub(crate) inner: Arc<Inner>,
}

/// The settings of a [`Cluster`], from [`Cluster::builder`]; ends in
/// [`connect`](Self::connect).
#[must_use = "a builder connects to nothing until `connect`"]
pub struct Builder {
    zones: Zones,
    open: Box<Open>,
    failover: Option<Failover>,
    home: Option<String>,
    compress_above: usize,
}

impl Builder {
    /// Use zone `name` while it is up, one of those in the [`Zones`] given.
    /// Without this it is the one that the environment variable `OXICACHE_ZONE`
    /// names, and if that is none of them, the first.
    pub fn home(mut self, name: impl Into<String>) -> Self {
        self.home = Some(name.into());
        self
    }

    /// What to do with a server that cannot be reached, instead of the
    /// default [`Failover`]. `None` keeps every server in the ring however
    /// it behaves, and the client in its home zone: a key then always goes to its
    /// own server and a failure is the call's error, never a move; and a server that
    /// refuses the token is an error at the start. (With a
    /// [`Dns`] every connection failure then looks the name up again.)
    pub fn failover(mut self, policy: impl Into<Option<Failover>>) -> Self {
        self.failover = policy.into();
        self
    }

    /// Store values whose MessagePack is longer than `bytes` LZ4-compressed,
    /// if that makes them smaller; without this, none are. Reading needs no
    /// setting: every client decompresses what it finds compressed, so
    /// clients may differ in their thresholds. The exception is the
    /// TypeScript client over HTTP, which cannot: it logs an error and takes
    /// the value for a miss.
    pub fn compress_above(mut self, bytes: usize) -> Self {
        self.compress_above = bytes;
        self
    }

    /// Connect to the servers of the home zone, or if that is down, of the first
    /// zone that is up, and authenticate. The others are not held up for longer
    /// than 2 s by a server that is down or late: it counts as failed, and joins
    /// when it answers. Having no zone up at all fails here, after 10 s at most if
    /// there is only one.
    ///
    /// A server that refuses the token (or does not speak the protocol, or is
    /// listed in the wrong zone) counts as down as well, if all servers of the zone
    /// that answer have an invalidation log. Other clients may go on using it, and
    /// without a log they would read there what this one has replaced elsewhere. So
    /// then it fails the zone, and here if no other zone is up. It always does with
    /// a [`failover`](Self::failover) of `None`, and so do servers of different zones
    /// if the zone was given no name. What is refused is only logged, by the
    /// `tracing` feature; [`Cluster::live`] has the servers in use.
    ///
    /// An address that is not `host:port`, a zone without servers, one whose name
    /// cannot be one or is listed twice, and a [`home`](Self::home) that is not listed are an
    /// [`Error::Io`] of kind `InvalidInput`, before anything is connected.
    ///
    /// The connections are served by the tokio runtime this is called on. If others
    /// use the client as well, that one has to keep running: a `current_thread`
    /// runtime does so only within `block_on`.
    pub async fn connect(self) -> Result<Cluster> {
        let cluster = self.unopened()?;
        let inner = &cluster.inner;
        inner.begin().await?;
        tokio::spawn(keep(Arc::downgrade(inner), inner.common.clone()));
        Ok(cluster)
    }

    /// The cluster, with nothing connected yet.
    fn unopened(self) -> Result<Cluster> {
        let common = Arc::new(Common {
            open: self.open,
            failover: self.failover,
            news: Arc::default(),
            several: self.zones.0.len() > 1,
            runtime: Runtime::here(),
        });
        let mut zones: Vec<Arc<Zone>> = Vec::new();
        for (name, servers) in self.zones.0 {
            if let Some(name) = &name {
                if !wire::is_label(name) {
                    return Err(invalid(format!("no zone can be called {name:?}")));
                }
                if zones.iter().any(|z| z.name() == &**name) {
                    return Err(invalid(format!("zone {name:?} is listed twice")));
                }
            }
            zones.push(Zone::new(zones.len(), name, servers, common.clone())?);
        }
        let place = |name: &str| zones.iter().position(|z| z.name() == name);
        let home = match self.home {
            Some(name) => {
                place(&name).ok_or_else(|| invalid(format!("home zone {name:?} is not listed")))?
            }
            None => {
                let name = std::env::var("OXICACHE_ZONE").unwrap_or_default();
                place(&name).unwrap_or(0)
            }
        };
        if zones.is_empty() {
            return Err(invalid("a cluster needs at least one zone"));
        }
        let inner = Arc::new(Inner {
            zones: zones.into(),
            home,
            state: AtomicUsize::new(home),
            turned: Notify::new(),
            common,
            compress_above: self.compress_above,
        });
        Ok(Cluster { inner })
    }
}

impl Inner {
    /// Go to the first zone that is up.
    async fn begin(&self) -> Result<()> {
        let patience = match self.zones.len() {
            1 => OPEN_TIMEOUT,
            _ => JOIN_TIMEOUT,
        };
        let is_strict = self.common.failover.is_none();
        let mut why: Option<Error> = None;
        for to in self.order() {
            let zone = &self.zones[to];
            match zone.call_up(patience, JOIN_TIMEOUT, true).await {
                Ok(()) => {
                    self.set(to);
                    return Ok(());
                }
                // It would not be better in the next one. Nor is a mistake passed over
                // without a policy.
                Err(e) if is_own(&e) || is_strict && is_wrong(&e) => return Err(e),
                // What waiting does not put right is what to tell.
                Err(e) if is_wrong(&e) && !why.as_ref().is_some_and(is_wrong) => why = Some(e),
                Err(e) => _ = why.get_or_insert(e),
            }
            if to != self.home {
                zone.close().await;
            }
        }
        // Nothing to spread keys over is not a cluster; the caller hears
        // why rather than getting one that fails every call.
        Err(why.unwrap_or(Error::NoZone))
    }
}

/// Whether an error is about how the cluster is set up, and not about servers
/// that are down.
fn is_wrong(e: &Error) -> bool {
    matches!(e, Error::Identity(_)) || is_own(e) || is_stranger(e)
}

/// Whether it is about what this client was given, whatever the servers are.
fn is_own(e: &Error) -> bool {
    matches!(e, Error::Io(e) if e.kind() == ErrorKind::InvalidInput)
}

/// Whether a server refuses the token, or does not speak the protocol.
pub(crate) fn is_stranger(e: &Error) -> bool {
    use Error::{InvalidStatus, ResponseTooLarge, Status};
    matches!(e, Status { .. } | InvalidStatus(_) | ResponseTooLarge(_))
}

impl Cluster {
    /// A cluster with settings of its own. `zones` are [`Zones`], or if there is
    /// only one, what [`connect`](Self::connect) or [`discover`](Self::discover)
    /// takes. `open` says how to connect to each server, given its host (IPv6
    /// without brackets) and port, so that each can have its own token or TLS;
    /// the rest are the builder's methods. It is asked again for a server that
    /// DNS adds, and for those of a zone that is turned to again.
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
    /// .compress_above(4096)
    /// .connect()
    /// .await?;
    /// ```
    pub fn builder(
        zones: impl Into<Zones>,
        open: impl Fn(&str, u16) -> Tcp + Send + Sync + 'static,
    ) -> Builder {
        Builder {
            zones: zones.into(),
            open: Box::new(open),
            failover: Some(Failover::default()),
            home: None,
            compress_above: lz4::OFF,
        }
    }

    /// The builder for servers that differ in nothing.
    fn alike(zones: impl Into<Zones>, token: impl AsRef<[u8]>) -> Builder {
        let tcp = Tcp::new(token);
        Self::builder(zones, move |_, _| tcp.clone())
    }

    /// Connect to every server of a cluster of one zone and authenticate with
    /// `token`; see [`Builder::connect`]. For several zones, or other settings,
    /// there is [`builder`](Self::builder).
    pub async fn connect(
        servers: impl IntoIterator<Item = impl ToString>,
        token: impl AsRef<[u8]>,
    ) -> Result<Self> {
        Self::alike(Servers::from(servers), token).connect().await
    }

    /// Connect to the servers at the addresses `dns` finds, as [`connect`](Self::connect)
    /// does to a list, and follow it: the name is looked up again on a
    /// timer, and at once (but at most every 5 s) when a server is dropped,
    /// and the ring is replaced when the servers changed. Calls under way
    /// finish on the server they went to, and servers that stay keep their
    /// connection. The name is for one zone; with several, each has its own
    /// ([`Zones`]).
    ///
    /// A first lookup that fails or finds nothing is an [`Error::Io`]; one
    /// that does so later changes nothing (the `tracing` feature logs it).
    /// See [`Dns`] for what an answer does change.
    ///
    /// Clients look up at different moments, and one that was running keeps
    /// a server that left for a few answers more. So for up to a refresh
    /// interval after a server joined, and [`Dns::remove_after`] of them
    /// after one left, they can disagree on which server owns some keys. A lease
    /// does not hold across the two, and without an invalidation log a delete
    /// by one may miss the value another has just stored. Give entries a TTL that
    /// bounds how stale they may get.
    ///
    /// ```ignore
    /// let c = Cluster::discover(
    ///     Dns::srv("_oxicache._tcp.cache-eu-1a.prod.svc.cluster.local"),
    ///     "s3cret",
    /// ).await?;
    /// ```
    pub async fn discover(dns: Dns, token: impl AsRef<[u8]>) -> Result<Self> {
        Self::alike(dns, token).connect().await
    }

    /// How many times a connection to a server in use has been re-established.
    #[doc(hidden)]
    pub fn reconnects(&self) -> u64 {
        let view = self.inner.zone().view();
        view.nodes.iter().map(|n| n.client.reconnects()).sum()
    }

    /// The name of the zone in use: home, or while that is down another.
    pub fn zone(&self) -> &str {
        self.inner.zone().name()
    }

    /// Which server of the zone in use has `key` right now, by name: its own, or
    /// the one that stands in for it while that is down. Empty if none does.
    pub fn node_for(&self, key: impl AsRef<[u8]>) -> String {
        let seat = self.inner.seat(key.as_ref());
        seat.map_or_else(String::new, |seat| seat.name().into())
    }

    /// The servers of the zone in use that are up, by name, in the order their
    /// addresses were given (or found by [`discover`](Self::discover)); the ones
    /// dropped after failing are missing until they answer.
    pub fn live(&self) -> Vec<String> {
        let view = self.inner.zone().view();
        view.up().map(|s| s.name().into()).collect()
    }

    /// One request whose body is `key`.
    async fn on_key<T: Reply>(&self, op: Op, key: &[u8]) -> Result<T> {
        self.send(key, op, Body::copy(key), None, T::reply).await
    }

    /// A GET of `key`, decoded as `V`: awaited, the value under `key`,
    /// `None` if there is none. [`Get::lease`] asks for a lease on a miss.
    pub fn get<V: DeserializeOwned>(&self, key: impl AsRef<[u8]>) -> Get<'_, V> {
        Get::new(self, key.as_ref())
    }

    /// A SET of `value` under `key`: awaited, it replaces what was there,
    /// with no expiry unless [`Set::ex`] gives it one (and [`Set::early`]
    /// an early refresh window); with [`Set::lease`] it stores only while
    /// that lease holds. A value too large for the server fails, and what was
    /// there is gone all the same.
    ///
    /// ```ignore
    /// c.set("session:9", &token).ex(Duration::from_secs(1800)).await?;
    /// ```
    pub fn set<K: AsRef<[u8]>, V: Serialize>(&self, key: K, value: V) -> Set<'_, K, V> {
        Set::new(self, key, value)
    }

    /// Remove `key`; whether there was anything to remove. That is what its
    /// server says, and the other zones are told to remove it too. If the answer
    /// is lost, the next server is asked to, and that is the one that says
    /// whether it had something.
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
        self.send(key, Op::Expire, body, None, bool::reply).await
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

    /// The most servers any zone has, dropped ones included, as far as is known:
    /// what works at home is to work in every zone.
    pub(crate) fn most_servers(&self) -> usize {
        let zones = self.inner.zones.iter();
        zones.map(|z| z.servers()).max().unwrap_or(0)
    }

    /// Round-trip an empty request to every server of the zone in use, dropped
    /// ones included: the way to find out a server is back before it is sent a
    /// ping. Waits for every server; the first failure to come back is the error.
    pub async fn ping(&self) -> Result<()> {
        let inner = &self.inner;
        let zone = inner.zone();
        let view = zone.view();
        let mut tasks = JoinSet::new();
        for node in view.nodes.iter().cloned() {
            tasks.spawn(async move { (node.client.ping().await, node) });
        }
        let mut first = None;
        while let Some(answer) = tasks.join_next().await {
            let (result, node) = joined(answer)?;
            inner.note(&node, &result);
            if let Err(e) = result {
                first.get_or_insert(e);
            }
        }
        // One of them may be another than it was, or have answered at last.
        zone.settle().await;
        first.map_or(Ok(()), Err)
    }
}

impl std::fmt::Debug for Cluster {
    /// The servers of the zones in use, each with its zone and the shape it is
    /// in: `cache-0 (a) up`, or `down` for one the failure policy has dropped from
    /// the ring. One without a place there goes by its address, and is `down` or
    /// `spare`.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut list = f.debug_list();
        for zone in &self.inner.zones {
            let view = zone.view();
            list.entries(view.nodes.iter().map(|node| {
                let (up, zone) = (node.is_up(), zone.name());
                match view.seat_of(node) {
                    Some(s) => format!("{} ({zone}) {}", s.name(), if up { "up" } else { "down" }),
                    None => format!("{} {}", node.client.addr, if up { "spare" } else { "down" }),
                }
            }));
        }
        list.finish()
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use super::*;
    use crate::Addr;

    /// A cluster of `zones`, not connected.
    fn unopened(zones: impl Into<Zones>) -> Result<Cluster> {
        Cluster::alike(zones, "t").unopened()
    }

    /// Have the servers of zone `at` say that they are these: a name and an
    /// instance each.
    async fn known(c: &Cluster, at: usize, who: &[(&str, u64)]) {
        let zone = &c.inner.zones[at];
        zone.open(JOIN_TIMEOUT).await.unwrap();
        for (node, &(name, instance)) in zone.view().nodes.iter().zip(who) {
            let zone = Some(zone.name()).filter(|name| !name.is_empty());
            node.client.identify(name, zone.unwrap_or("a"), instance);
        }
        zone.settle().await;
    }

    /// A cluster of one zone, whose servers said that they are these.
    async fn one(servers: &[&str], who: &[(&str, u64)]) -> Cluster {
        let c = unopened(servers).unwrap();
        known(&c, 0, who).await;
        c
    }

    /// Have the server at address `at` of the zone in use be one that is down.
    fn drop_out(c: &Cluster, at: usize) {
        c.inner.zone().view().nodes[at].drop_out();
    }

    /// The last server of a zone is down a moment before whoever dropped it has the
    /// client leave the zone. Others who come by just then wait too, and do not take
    /// it for a client that has nowhere to go.
    #[tokio::test(start_paused = true)]
    async fn whoever_finds_its_zone_down_waits_for_the_next() {
        for zones in 1..=2 {
            let of = [("a", ["h:1"]), ("b", ["h:2"])];
            let mut given = Zones::new();
            for (name, servers) in of.into_iter().take(zones) {
                given = given.zone(name, servers);
            }
            let several = zones > 1;
            for calls in [false, true] {
                let c = unopened(given.clone()).unwrap();
                known(&c, 0, &[("a-0", 1)]).await;
                let is_there = c.inner.seat(b"k").is_some();
                assert!(is_there && !c.inner.is_turning());
                drop_out(&c, 0);
                if calls {
                    assert_eq!(c.inner.seat(b"k").is_none(), several);
                }
                // Nothing turns this client, so it waits for as long as it can.
                let start = Instant::now();
                c.inner.turned().await;
                assert_eq!(start.elapsed() > JOIN_TIMEOUT, several);
                assert_eq!(c.inner.is_turning(), several);
            }
        }
    }

    /// What each server is asked for: its own host and port, once however
    /// often it is listed.
    #[tokio::test]
    async fn every_server_is_connected_to_its_own_way() {
        let asked = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let seen = asked.clone();
        let servers = ["10.0.0.1:1", "[2001:db8::1]:2", "cache-a:3", "10.0.0.1:1"];
        let builder = Cluster::builder(servers, move |host, port| {
            seen.lock().push(format!("{host} {port}"));
            Tcp::new("t")
        });
        let c = builder.unopened().unwrap();
        c.inner.zone().open(JOIN_TIMEOUT).await.unwrap();
        let asked = asked.lock();
        assert_eq!(*asked, ["10.0.0.1 1", "2001:db8::1 2", "cache-a 3"]);
    }

    /// The name places the keys, the address only says where to connect.
    #[tokio::test]
    async fn a_server_keeps_its_keys_at_any_address() {
        let (first, second) = (("Cache-0", 1), ("cache/1", 2));
        let a = one(&["10.0.0.1:4433", "10.0.0.2:4433"], &[first, second]).await;
        let b = one(&["b.example:443", "a.example:80"], &[second, first]).await;
        assert_eq!(a.live(), ["Cache-0", "cache/1"]);
        assert_eq!(b.live(), ["cache/1", "Cache-0"]);
        for i in 0..1000 {
            let key = format!("key:{i}");
            assert_eq!(a.node_for(&key), b.node_for(&key), "{key}");
        }
    }

    #[tokio::test]
    async fn what_no_cluster_can_be_made_of_is_an_error() {
        let is_invalid = |c: Result<Cluster>| {
            let e = c.map(drop).unwrap_err();
            assert!(
                matches!(&e, Error::Io(e) if e.kind() == ErrorKind::InvalidInput),
                "{e:?}"
            );
            e.to_string()
        };
        let bad = [
            "cache-a",
            "::1:4433",
            "[cache-a]:4433",
            "cache-a:65536",
            "cache-a:+80",
            "cache a:4433",
            "cache-a/b:4433",
            ":4433",
        ];
        for bad in bad {
            assert!(is_invalid(unopened([bad, "b:1"])).contains(bad));
            let in_the_second = Zones::new().zone("a", ["a:1"]).zone("b", [bad]);
            assert!(is_invalid(unopened(in_the_second)).contains(bad));
        }
        is_invalid(unopened([""; 0]));
        is_invalid(unopened(Zones::new()));
        let zones = || Zones::new().zone("a", ["a:1"]).zone("b", ["b:1"]);
        let twice = is_invalid(unopened(zones().zone("a", ["c:1"])));
        assert!(twice.contains("\"a\" is listed twice"), "{twice}");
        for name in ["", "a b"] {
            let bad = is_invalid(unopened(zones().zone(name, ["c:1"])));
            assert!(bad.contains(&format!("called {name:?}")), "{bad}");
        }
        let nowhere = is_invalid(Cluster::alike(zones(), "t").home("c").unopened());
        assert!(nowhere.contains("\"c\" is not listed"), "{nowhere}");
    }

    /// The first zone listed is home, or the one that is named.
    #[tokio::test]
    async fn a_client_begins_at_home() {
        let zones = || Zones::new().zone("b", ["x:1"]).zone("a", ["x:2", "x:3"]);
        let c = unopened(zones()).unwrap();
        assert_eq!((c.zone(), c.most_servers()), ("b", 2));
        let c = Cluster::alike(zones(), "t").home("a").unopened().unwrap();
        assert_eq!(c.zone(), "a");
        assert_eq!(c.inner.order().collect::<Vec<_>>(), [1, 0]);
    }

    /// Which server a key goes to, and when it goes to none.
    #[tokio::test]
    async fn neighbours_stand_in_until_the_zone_is_down() {
        let zones = Zones::new().zone("a", ["x:1", "x:2"]).zone("b", ["x:3"]);
        let c = unopened(zones).unwrap();
        assert_eq!(c.node_for("k"), "", "nobody has said who they are");
        known(&c, 0, &[("1", 1), ("2", 2)]).await;
        let key = (0..).map(|i| format!("key:{i}"));
        let key = key.into_iter().find(|k| c.node_for(k) == "1").unwrap();
        let view = c.inner.zone().view();
        // Refused, so once is enough.
        let refused = || Err::<(), _>(Error::Io(ErrorKind::ConnectionRefused.into()));
        c.inner.note(&view.nodes[0], &refused());
        assert_eq!(
            (&*c.node_for(&key), c.inner.is_turning()),
            ("1", false),
            "not a new failure"
        );
        drop_out(&c, 0);
        assert_eq!((&*c.node_for(&key), c.inner.is_turning()), ("2", false));
        drop_out(&c, 1);
        c.inner.dropped(&view.nodes[1]);
        assert_eq!((&*c.node_for(&key), c.inner.is_turning()), ("", true));
        // No zone is up: the key's own server is tried, unless it takes more.
        c.inner.set(OUT);
        assert_eq!(c.node_for(&key), "1");
        c.inner.dropped(&view.nodes[1]);
        assert!(!c.inner.is_turning(), "another round is due only later");
    }

    #[tokio::test]
    async fn a_zone_is_up_while_enough_of_its_servers_are() {
        let policy = Failover {
            min_up: NonZeroUsize::new(2).unwrap(),
            ..Failover::default()
        };
        let servers = ["x:1", "x:2", "x:3"];
        let c = Cluster::alike(servers, "t").failover(policy).unopened();
        let c = c.unwrap();
        known(&c, 0, &[("1", 1), ("2", 2), ("3", 3)]).await;
        drop_out(&c, 0);
        assert!(c.inner.zone().is_up());
        assert_ne!(c.node_for("k"), "");
        drop_out(&c, 1);
        assert!(!c.inner.zone().is_up());
        c.inner.steer(false).await;
        assert_eq!(c.node_for("k"), "", "the last one is not to get it all");
        assert_eq!(c.live(), ["3"]);
        assert!(matches!(c.get::<u8>("k").await, Err(Error::NoZone)));
        c.inner.zone().view().nodes[0].answered();
        c.inner.steer(false).await;
        assert_ne!(c.node_for("k"), "");
        // With fewer servers it takes them all.
        let c = Cluster::alike(["x:1"], "t").failover(policy).unopened();
        let c = c.unwrap();
        known(&c, 0, &[("1", 1)]).await;
        assert!(c.inner.zone().is_up());
        drop_out(&c, 0);
        assert!(!c.inner.zone().is_up());
    }

    /// Half of the servers have to be there, those that never were included.
    #[tokio::test(start_paused = true)]
    async fn home_is_steady_once_half_of_it_was_up_for_a_while() {
        let minute = Duration::from_secs(60);
        let c = unopened(["x:1", "x:2", "x:3", "x:4", "x:5"]).unwrap();
        // The last two are one server.
        known(&c, 0, &[("1", 1), ("2", 2), ("3", 3), ("3", 3)]).await;
        let view = c.inner.zone().view();
        let is_steady = || view.is_steady_for(minute);
        view.nodes[4].drop_out();
        assert!(!is_steady(), "nobody knows for how long they were up");
        tokio::time::advance(minute).await;
        assert!(is_steady(), "three of four");
        drop_out(&c, 0);
        assert!(is_steady(), "two of four");
        drop_out(&c, 1);
        assert!(!is_steady(), "one of four");
        tokio::time::advance(Duration::from_secs(1)).await;
        view.nodes[0].answered();
        assert!(!is_steady(), "just now");
        tokio::time::advance(minute - Duration::from_secs(1)).await;
        assert!(!is_steady());
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(is_steady());
        // Down for a moment, and it begins again.
        drop_out(&c, 0);
        view.nodes[0].answered();
        assert!(!is_steady());
    }

    /// One server under two addresses is used once: under the one it had, or
    /// the other while that is down.
    #[tokio::test]
    async fn one_server_at_two_addresses_is_one() {
        let c = one(&["x:1", "x:2", "x:3"], &[("1", 7), ("1", 7), ("2", 8)]).await;
        let zone = c.inner.zone();
        let used = || {
            let view = zone.view();
            let addrs = view.seats.iter().map(|s| s.node.client.addr.to_string());
            addrs.collect::<Vec<_>>()
        };
        assert_eq!(used(), ["x:1", "x:3"]);
        assert_eq!(format!("{c:?}"), r#"["1 (a) up", "x:2 spare", "2 (a) up"]"#);
        let first = zone.view().nodes[0].clone();
        drop_out(&c, 0);
        zone.settle().await;
        assert_eq!(used(), ["x:2", "x:3"]);
        first.answered();
        zone.settle().await;
        assert_eq!(used(), ["x:2", "x:3"], "it stays where it is");
    }

    /// Many calls find out at once that a server is another one: they do not each
    /// have to wait for all before them to ask the servers.
    #[tokio::test]
    async fn calls_that_settle_at_once_do_it_together() {
        let c = one(&["x:1", "x:2"], &[("1", 7), ("2", 8)]).await;
        let zone = c.inner.zone();
        let before = zone.times_settled();
        let mut calls = JoinSet::new();
        for _ in 0..20 {
            let zone = zone.clone();
            calls.spawn(async move { zone.settle().await });
        }
        calls.join_all().await;
        let times = zone.times_settled() - before;
        assert!((1..=2).contains(&times), "{times}");
        // A call that comes later has it done again.
        zone.settle().await;
        assert_eq!(zone.times_settled(), before + times + 1);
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
        let servers: Vec<_> = (1..=nodes.len()).map(|port| format!("a:{port}")).collect();
        let c = unopened(servers).unwrap();
        let who: Vec<_> = nodes.iter().zip(1..).map(|(n, i)| (*n, i)).collect();
        known(&c, 0, &who).await;
        assert_eq!(c.live(), nodes, "in order");
        let routes = field("route");
        assert!(!routes.is_empty());
        for r in &routes {
            assert_eq!(c.node_for(r[0]), r[1], "{}", r[0]);
        }
        let down = field("down")[0][0];
        let i = nodes.iter().position(|n| *n == down).unwrap();
        drop_out(&c, i);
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

    /// A request refused before it is sent asked the server nothing, so it
    /// is not the answer that puts a dropped server back in the ring.
    #[tokio::test]
    async fn a_request_too_large_to_send_is_not_an_answer() {
        let c = one(&["127.0.0.1:1"], &[("a", 1)]).await;
        drop_out(&c, 0);
        let key = vec![0; wire::MAX_FRAME + 1];
        let refused = c.del(&key).await;
        assert!(matches!(refused, Err(Error::RequestTooLarge(_))));
        assert!(c.live().is_empty(), "still dropped");
    }

    /// It is in time, or news, and not left out until it is asked again. Without a
    /// grace the time ends as the first answers, and so as the others do.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn one_that_answers_as_the_time_ends_is_used() {
        use oxicache_server::{Cache, Options, Server};

        let one = NonZeroUsize::MIN;
        let cache = Arc::new(Cache::new(NonZeroUsize::new(1 << 20).unwrap(), one));
        let servers: Vec<_> = (0..8)
            .map(|i| {
                let opts = Options::new("t").identity(&format!("s{i}"), "a");
                let any = "127.0.0.1:0".parse().unwrap();
                Server::bind(any, cache.clone(), opts).unwrap().start()
            })
            .collect();
        let addrs: Vec<_> = servers.iter().map(|s| s.local_addr()).collect();
        let c = unopened(addrs).unwrap();
        let zone = c.inner.zone();
        zone.call_up(JOIN_TIMEOUT, JOIN_TIMEOUT, true)
            .await
            .unwrap();
        for round in 0..300 {
            zone.call_up(JOIN_TIMEOUT, Duration::ZERO, false)
                .await
                .unwrap();
            let start = Instant::now();
            while c.live().len() < servers.len() {
                assert!(
                    start.elapsed() < JOIN_TIMEOUT,
                    "round {round}: {:?}",
                    c.live()
                );
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
    }
}
