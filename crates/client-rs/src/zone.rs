//! One zone of a cluster: its servers, who they say they are, and the ring that
//! spreads the keys over them.
//!
//! A zone is given as addresses ([`Zones`], [`Servers`]) and is connected to only
//! once it is needed ([`Zone::call_up`]). From then on who its servers are
//! ([`View`]) is kept up to date ([`Zone::settle`]) until it is left
//! ([`Zone::close`]).

use std::collections::{BTreeMap, BTreeSet};
use std::io::ErrorKind;
use std::sync::atomic::{AtomicU64, Ordering::AcqRel};
use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;

use oxicache_wire::Identity;
use parking_lot::RwLock;
use tokio::sync::{Mutex, Notify};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::Instant;

use crate::cluster::is_stranger;
use crate::dns::{Dns, Members};
use crate::node::{Failover, Node};
use crate::ring::Ring;
use crate::{Addr, Error, Result, Runtime, Tcp};

/// Where the servers of one zone are: made from a list of addresses, or from a
/// [`Dns`] name.
///
/// An address is a [`SocketAddr`](std::net::SocketAddr), `ip:port`, `[ipv6]:port` or `host:port`. A
/// host name is looked up again on every reconnect, so a server that moves
/// to a new address is followed. A server on the same machine can be reached at
/// the absolute path of its Unix socket (`--unix-socket`), for less CPU per
/// request, and without TLS.
#[derive(Clone, Debug)]
pub struct Servers(Source);

#[derive(Clone, Debug)]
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

/// The zones of a cluster, each with its servers, in the order a client turns to
/// them when the one it uses goes down. The first is the client's home, unless
/// [`Builder::home`](crate::Builder::home) says otherwise.
///
/// ```
/// use oxicache_client::{Dns, Zones};
///
/// let zones = Zones::new()
///     .zone("eu-1a", ["10.0.1.1:4433", "10.0.1.2:4433"])
///     .zone("eu-1b", Dns::host("cache-eu-1b.prod.svc.cluster.local", 4433));
/// ```
///
/// Where one zone is all there is, its [`Servers`] do for this, and the zone is
/// called whatever they say.
#[derive(Clone, Debug, Default)]
pub struct Zones(pub(crate) Vec<(Option<Box<str>>, Servers)>);

impl Zones {
    /// None yet.
    pub fn new() -> Self {
        Self::default()
    }

    /// Add the zone that its servers call `name` (`--zone`). One that says it is
    /// in another is not used.
    #[must_use]
    pub fn zone(mut self, name: impl Into<String>, servers: impl Into<Servers>) -> Self {
        let name = name.into().into_boxed_str();
        self.0.push((Some(name), servers.into()));
        self
    }
}

impl<S: Into<Servers>> From<S> for Zones {
    fn from(servers: S) -> Self {
        Self(vec![(None, servers.into())])
    }
}

/// A mistake in what the cluster was given.
pub(crate) fn invalid(why: impl Into<Box<str>>) -> Error {
    Error::Io(std::io::Error::new(
        ErrorKind::InvalidInput,
        String::from(why.into()),
    ))
}

/// The addresses of a list, each once, in the order given.
fn listed(servers: &[String]) -> Result<Vec<Addr>> {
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
        return Err(invalid("a cluster needs at least one server in every zone"));
    }
    Ok(addrs)
}

/// What a [`Cluster::builder`](crate::Cluster::builder) is given: how to connect
/// to the server at a host and port.
pub(crate) type Open = dyn Fn(&str, u16) -> Tcp + Send + Sync;

/// What all zones of a cluster have in common.
pub(crate) struct Common {
    pub(crate) open: Box<Open>,
    pub(crate) failover: Option<Failover>,
    /// What the times in [`Node`] are counted from.
    pub(crate) epoch: Instant,
    /// Told when a server says it is another than before, or is dropped or
    /// back, and when the cluster is gone.
    pub(crate) news: Arc<Notify>,
    /// Whether there are several zones, which takes an invalidation log.
    pub(crate) several: bool,
    pub(crate) runtime: Runtime,
}

/// A server with a place on its zone's ring.
pub(crate) struct Seat {
    pub(crate) name: Box<str>,
    /// The number the client gave who it is: what is sent to it goes to this
    /// server, or nowhere ([`Client::start`](crate::Client::start)).
    pub(crate) who: u64,
    /// Whether it writes updates to an invalidation log.
    pub(crate) has_log: bool,
    pub(crate) node: Arc<Node>,
}

impl Seat {
    /// Whether it is still this server that is at the address.
    pub(crate) fn is_there(&self) -> bool {
        let who = self.node.client.who();
        who.is_some_and(|who| who.number == self.who)
    }
}

/// The servers of a zone and their ring. Never changed, only replaced as
/// a whole; a call keeps the servers it started with, and so their
/// connections, until it is answered.
pub(crate) struct View {
    /// Every address there is, in the order given; none if the zone is not in
    /// use.
    pub(crate) nodes: Box<[Arc<Node>]>,
    /// Those of them that have a place on the ring, in the same order.
    pub(crate) seats: Box<[Arc<Seat>]>,
    ring: Ring,
}

impl View {
    fn new(nodes: Vec<Arc<Node>>, seats: Vec<Arc<Seat>>) -> Self {
        let names: Vec<&str> = seats.iter().map(|s| &*s.name).collect();
        Self {
            ring: Ring::new(&names),
            nodes: nodes.into(),
            seats: seats.into(),
        }
    }

    /// Which of the servers `live` takes has `key`: the first on the ring, or
    /// if it takes none, the key's own. `None` if there are none at all.
    pub(crate) fn locate(
        &self,
        key: &[u8],
        mut live: impl FnMut(&Seat) -> bool,
    ) -> Option<(usize, &Arc<Seat>)> {
        let at = match self.seats.len() {
            0 => return None,
            1 => 0,
            _ => self.ring.locate(key, |i| live(&self.seats[i])),
        };
        Some((at, &self.seats[at]))
    }

    /// The place `node` has on the ring. It has none if it never answered, or was
    /// refused, or is another address of a server that has one.
    pub(crate) fn seat_of(&self, node: &Node) -> Option<&Arc<Seat>> {
        self.seats.iter().find(|s| std::ptr::eq(&*s.node, node))
    }

    /// The servers that are up.
    pub(crate) fn up(&self) -> impl Iterator<Item = &Arc<Seat>> {
        self.seats.iter().filter(|s| s.node.is_up())
    }

    /// Whether `node` is another address of a server that has a place, or was until
    /// that moved.
    fn is_twin(&self, node: &Node) -> bool {
        let who = node.client.who();
        let has_name = |s: &&Arc<Seat>| who.as_ref().is_some_and(|w| w.identity.name == s.name);
        let seat = self.seats.iter().find(has_name);
        seat.is_some_and(|s| !std::ptr::eq(&*s.node, node))
    }

    /// How many servers have to be up for the zone to be, if that is `min` of them,
    /// or all if it has fewer.
    fn min_up(&self, min: usize) -> usize {
        match min {
            0 | 1 => min,
            _ => min.min(self.nodes.iter().filter(|n| !self.is_twin(n)).count()),
        }
    }

    /// Whether half of the servers are up and were for `time`. An address where
    /// nobody has answered counts as one, but not another address of the same
    /// server.
    pub(crate) fn is_steady_for(&self, time: Duration) -> bool {
        let nodes = self.nodes.iter();
        let is_unseated = |n: &Node| n.is_up() && self.seat_of(n).is_none();
        let spare = nodes.filter(|n| self.is_twin(n) || is_unseated(n));
        let there = self.nodes.len() - spare.count();
        let steady = self.seats.iter().filter(|s| s.node.is_up_for(time));
        steady.count() * 2 >= there
    }
}

/// How long a server may take to answer a ping before the others go on
/// without it.
pub(crate) const JOIN_TIMEOUT: Duration = Duration::from_secs(2);
/// The least time between two lookups when failing servers ask for them;
/// a second failure within it waits for its end.
const LOOKUP_GAP: Duration = Duration::from_secs(5);

pub(crate) struct Zone {
    /// Its place among the zones.
    at: usize,
    /// What it was given as, or if it was given no name, what the first of its
    /// servers to say so calls it.
    name: OnceLock<Box<str>>,
    /// Whether it was given one.
    is_named: bool,
    source: Listed,
    common: Arc<Common>,
    /// Replaced under `refused` only; see [`View`].
    view: RwLock<Arc<View>>,
    /// Held while the view is made anew: why servers are not used that say who
    /// they are.
    refused: Mutex<BTreeSet<String>>,
    /// How many times it was begun: what one of the calls that wait for it asked
    /// for, the next time does for all of them.
    begun: AtomicU64,
    /// Told when a server is dropped: what [`watch`] waits on between lookups,
    /// if anything does.
    wake: Arc<Notify>,
    /// That task, while the zone is in use.
    watcher: parking_lot::Mutex<Option<JoinHandle<()>>>,
    /// What DNS answered last, for when it does not.
    known: parking_lot::Mutex<Vec<Addr>>,
}

/// A [`Servers`] whose addresses are known to be some.
enum Listed {
    At(Vec<Addr>),
    Dns(Dns),
}

impl Zone {
    /// The zone at place `at`, not connected to.
    pub(crate) fn new(
        at: usize,
        name: Option<Box<str>>,
        servers: Servers,
        common: Arc<Common>,
    ) -> Result<Arc<Self>> {
        Ok(Arc::new(Self {
            at,
            is_named: name.is_some(),
            name: name.map(OnceLock::from).unwrap_or_default(),
            source: match servers.0 {
                Source::Listed(servers) => Listed::At(listed(&servers)?),
                Source::Dns(dns) => Listed::Dns(dns),
            },
            common,
            view: RwLock::new(Arc::new(View::new(Vec::new(), Vec::new()))),
            refused: Mutex::default(),
            begun: AtomicU64::new(0),
            wake: Arc::default(),
            watcher: parking_lot::Mutex::default(),
            known: parking_lot::Mutex::default(),
        }))
    }

    /// What it is called; nothing until a server says so, if it was given no
    /// name.
    pub(crate) fn name(&self) -> &str {
        self.name.get().map_or("", |name| name)
    }

    pub(crate) fn view(&self) -> Arc<View> {
        self.with_view(Arc::clone)
    }

    pub(crate) fn with_view<T>(&self, f: impl FnOnce(&Arc<View>) -> T) -> T {
        f(&self.view.read())
    }

    /// How many servers it has, those that are down included; of one that is not
    /// in use, how many are listed.
    pub(crate) fn servers(&self) -> usize {
        let seats = self.with_view(|v| v.seats.len());
        match &self.source {
            Listed::At(addrs) if seats == 0 => addrs.len(),
            _ => seats,
        }
    }

    /// Whether enough of its servers are up.
    pub(crate) fn is_up(&self) -> bool {
        let failover = self.common.failover;
        let min = failover.map_or(0, |f| f.min_up.get());
        self.with_view(|v| {
            let min = v.min_up(min);
            !v.seats.is_empty() && v.up().take(min).count() == min
        })
    }

    /// Why those of its servers are not used that say who they are.
    pub(crate) async fn refused(&self) -> Vec<String> {
        self.refused.lock().await.iter().cloned().collect()
    }

    #[cfg(test)]
    pub(crate) fn times_settled(&self) -> u64 {
        self.begun.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// DNS may know where a server is that was dropped.
    pub(crate) fn look_again(&self) {
        self.wake.notify_one();
    }

    /// Whether every server that says it is `who` can be one of this zone; if
    /// not, why the one at `addr` cannot.
    fn misfit(&self, addr: &Addr, who: &Identity) -> Option<String> {
        let name = self.name.get_or_init(|| who.zone.clone());
        if *name != who.zone {
            return Some(format!(
                "server refused: the one at {addr} is in zone {:?} and not in {name:?}",
                who.zone
            ));
        }
        (self.common.several && !who.has_log).then(|| {
            format!(
                "server refused: the one at {addr} has no invalidation log, \
                 which it takes to have several zones"
            )
        })
    }

    /// Whether a client may start without those of the servers in `view` that
    /// refuse it, or that it refuses.
    ///
    /// Others may go on using them, as they have another token or a list of their
    /// own. The two then change a key at different servers, and with a log each
    /// server hears of what was changed at the other. Without one it could go on
    /// answering with an old value.
    fn can_do_without(&self, view: &View) -> bool {
        let mut who = view.nodes.iter().filter_map(|n| n.client.who());
        self.common.failover.is_some() && who.all(|w| w.identity.has_log)
    }

    /// Connect to the servers, if the zone is not in use, and ask each whether it
    /// is there; an error if too few are for the zone to be up.
    ///
    /// Waits for them all, up to `patience`, or `grace` once enough have
    /// answered: one that is not up by then is not used until it answers. Nor is a
    /// server that refuses the token, or does not speak the protocol, or is not of
    /// this zone. But at the `start` of a client that is the error, unless it
    /// [can do without](Self::can_do_without).
    pub(crate) async fn call_up(
        self: &Arc<Self>,
        patience: Duration,
        grace: Duration,
        start: bool,
    ) -> Result<()> {
        let begun = Instant::now();
        self.open(patience).await?;
        let view = self.view();
        let mut asked = JoinSet::new();
        for (i, node) in view.nodes.iter().enumerate() {
            let (node, news) = (node.clone(), self.common.news.clone());
            asked.spawn(async move {
                let result = node.client.ping().await;
                // Also when nobody waits for it any more.
                if result.is_ok() && node.answered() {
                    news.notify_one();
                }
                (i, result)
            });
        }
        let min = self.common.failover.map_or(1, |f| f.min_up.get());
        let min = view.min_up(min);
        // The first of a server that is down, and of one that is there but cannot be
        // used.
        let mut down: Option<Error> = None;
        let mut wrong: Option<Error> = None;
        let mut waiting: BTreeSet<_> = (0..view.nodes.len()).collect();
        let mut up = 0;
        while !waiting.is_empty() {
            let until = begun + if up >= min { grace } else { patience };
            let Ok(Some(result)) = tokio::time::timeout_at(until, asked.join_next()).await else {
                break;
            };
            let (i, result) = joined(result)?;
            waiting.remove(&i);
            match result {
                Ok(()) => up += 1,
                Err(e) => {
                    view.nodes[i].drop_out(self.common.failover);
                    let why = if is_stranger(&e) {
                        &mut wrong
                    } else {
                        &mut down
                    };
                    why.get_or_insert(e);
                }
            }
            // What the others answer changes nothing.
            if start && wrong.is_some() && !self.can_do_without(&view) {
                break;
            }
        }
        for i in waiting {
            view.nodes[i].drop_out(self.common.failover);
        }
        // One may have answered just then.
        while let Some(result) = asked.try_join_next() {
            if let Ok((i, Ok(()))) = joined(result) {
                view.nodes[i].answered();
            }
        }
        // They go on, and are news when they answer.
        asked.detach_all();
        self.settle().await;
        let mut is_good = up > 0 && self.is_up();
        if start {
            let who = view.nodes.iter().filter_map(|n| Some((n, n.client.who()?)));
            let mut misfits = who.filter_map(|(n, who)| self.misfit(&n.addr, &who.identity));
            let misfit = misfits.next();
            // Without a name the zone is that of the first server to be up, and which
            // one that is differs from client to client.
            let is_sure = self.is_named || misfit.is_none();
            wrong = wrong.or(misfit.map(Error::Identity));
            is_good &= wrong.is_none() || is_sure && self.can_do_without(&view);
        }
        if is_good {
            return Ok(());
        }
        if let Some(e) = wrong {
            return Err(e);
        }
        let refused = self.refused().await;
        Err(match down {
            _ if !refused.is_empty() => Error::Identity(refused.join("; ")),
            Some(e) => e,
            None if up > 0 => Error::NoZone,
            None => Error::Io(std::io::Error::new(
                ErrorKind::TimedOut,
                format!("no server answered in {patience:?}"),
            )),
        })
    }

    /// Find the servers and have a client for each, if there are none yet.
    pub(crate) async fn open(self: &Arc<Self>, patience: Duration) -> Result<()> {
        // Before the lookup, for nobody to do it twice.
        let _refused = self.refused.lock().await;
        if self.with_view(|v| !v.nodes.is_empty()) {
            return Ok(());
        }
        let (addrs, dns) = match &self.source {
            Listed::At(addrs) => (addrs.clone(), None),
            Listed::Dns(dns) => {
                let servers = self.look_up(dns, patience).await?;
                (servers, Some(dns.clone()))
            }
        };
        let nodes: Vec<_> = addrs.iter().map(|addr| self.node(addr)).collect();
        for node in &nodes {
            node.client.check()?;
        }
        *self.view.write() = Arc::new(View::new(nodes, Vec::new()));
        if let Some(dns) = dns {
            let task = tokio::spawn(watch(Arc::downgrade(self), self.wake.clone(), dns, addrs));
            *self.watcher.lock() = Some(task);
        }
        Ok(())
    }

    /// Where DNS says the servers are, or said last if it does not now.
    async fn look_up(&self, dns: &Dns, patience: Duration) -> Result<Vec<Addr>> {
        let answer = tokio::time::timeout(patience, dns.lookup()).await;
        let answer = answer.unwrap_or_else(|_| {
            let why = format!("dns: no answer in {patience:?}");
            Err(std::io::Error::new(ErrorKind::TimedOut, why))
        });
        let mut known = self.known.lock();
        match answer {
            Ok(servers) => {
                known.clone_from(&servers);
                Ok(servers)
            }
            Err(e) if known.is_empty() => Err(e.into()),
            Err(_e) => {
                #[cfg(feature = "tracing")]
                tracing::warn!(error = %_e, "discovery failed, trying the servers known");
                // They may be elsewhere by now.
                self.look_again();
                Ok(known.clone())
            }
        }
    }

    /// A client of the server at `addr`.
    fn node(&self, addr: &Addr) -> Arc<Node> {
        let (host, port) = addr.host_port();
        let Common {
            open, epoch, news, ..
        } = &*self.common;
        Node::new(addr, self.at, open(&host, port), news, *epoch)
    }

    /// Let go of the servers: calls under way finish where they are.
    pub(crate) async fn close(&self) {
        let watcher = self.watcher.lock().take();
        if let Some(watcher) = watcher {
            watcher.abort();
            // It goes on until it next waits, and could have servers join after this.
            let _ = watcher.await;
        }
        let mut refused = self.refused.lock().await;
        refused.clear();
        *self.view.write() = Arc::new(View::new(Vec::new(), Vec::new()));
    }

    /// Give every server that says who it is its place, by what they say now.
    ///
    /// In a task of its own: a caller may stop being polled halfway, and must
    /// not keep the others from it.
    pub(crate) async fn settle(self: &Arc<Self>) {
        let zone = self.clone();
        // Not a load: whoever adds to it next sees what led here.
        let begun = self.begun.fetch_add(0, AcqRel);
        let settling = async move {
            zone.replace(Vec::new(), &BTreeSet::new(), Some(begun))
                .await;
        };
        // Cancelled only with the runtime, and then nobody is left to serve.
        if let Err(e) = self.common.runtime.spawn(settling).await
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
    ///
    /// Not done if it was begun since there were `unless` of them.
    async fn replace(&self, joined: Vec<Arc<Node>>, left: &BTreeSet<Addr>, unless: Option<u64>) {
        // One at a time, and the view does not change meanwhile.
        let mut refused = self.refused.lock().await;
        if unless.is_some_and(|begun| begun != self.begun.fetch_add(0, AcqRel)) {
            return;
        }
        self.begun.fetch_add(1, AcqRel);
        let old = self.view();
        let mut nodes: Vec<_> = old.nodes.to_vec();
        nodes.retain(|n| !left.contains(&n.addr));
        nodes.extend(joined);

        let mut named: BTreeMap<Box<str>, Vec<usize>> = BTreeMap::new();
        let mut now_refused = BTreeSet::new();
        for (at, node) in nodes.iter().enumerate() {
            if let Some(who) = node.client.who() {
                if let Some(why) = self.misfit(&node.addr, &who.identity) {
                    now_refused.insert(why);
                } else {
                    let name = who.identity.name.clone();
                    named.entry(name).or_default().push(at);
                }
            }
        }
        let mut seated = BTreeSet::new();
        for (name, at) in named {
            match choose(&old, &nodes, &name, &at).await {
                Ok(at) => _ = seated.insert(at),
                Err(why) => _ = now_refused.insert(why),
            }
        }
        #[cfg(feature = "tracing")]
        for why in now_refused.difference(&refused) {
            tracing::error!("{why}");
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
                let fits = self.misfit(&node.addr, &who.identity).is_none();
                (fits && names.insert(who.identity.name.clone())).then(|| {
                    Arc::new(Seat {
                        name: who.identity.name.clone(),
                        who: who.number,
                        has_log: who.identity.has_log,
                        node: node.clone(),
                    })
                })
            })
            .collect();
        *self.view.write() = Arc::new(View::new(nodes, seats));
    }
}

impl Drop for Zone {
    fn drop(&mut self) {
        if let Some(watcher) = self.watcher.get_mut() {
            watcher.abort();
        }
    }
}

/// Which of the servers `at` is the one called `name`, or why none is.
async fn choose(
    old: &View,
    nodes: &[Arc<Node>],
    name: &str,
    at: &[usize],
) -> std::result::Result<usize, String> {
    if let [only] = *at {
        return Ok(only);
    }
    let instances = |at: &[usize]| -> BTreeSet<u64> {
        let who = at.iter().filter_map(|&at| nodes[at].client.who());
        who.map(|w| w.identity.instance).collect()
    };
    let up = if instances(at).len() > 1 {
        let mut asked = JoinSet::new();
        for &at in at {
            let node = nodes[at].clone();
            asked.spawn(async move { (at, is_there(&node).await) });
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
        up
    } else {
        let up = at.iter().filter(|&&at| nodes[at].is_up());
        up.copied().collect()
    };
    let at = if up.is_empty() { at } else { &up };
    // The one that has the place keeps it if nothing speaks against it.
    let has = old.seats.iter().find(|s| &*s.name == name);
    let has_it = |&at: &usize| has.is_some_and(|seat| Arc::ptr_eq(&seat.node, &nodes[at]));
    Ok(at.iter().copied().find(has_it).unwrap_or(at[0]))
}

/// Whether a server answers a ping in reasonable time.
pub(crate) async fn is_there(node: &Node) -> bool {
    let ping = tokio::time::timeout(JOIN_TIMEOUT, node.client.ping()).await;
    matches!(ping, Ok(Ok(())))
}

/// Look `dns` up again [`Dns::refresh`] after the last scheduled lookup, and
/// sooner when a server is dropped, and keep the servers at what [`Members`]
/// makes of the answers after `first`. Ends with the zone's use.
async fn watch(zone: Weak<Zone>, wake: Arc<Notify>, dns: Dns, first: Vec<Addr>) {
    let mut members = Members::new(&first, dns.remove_after);
    let mut last = Instant::now();
    let mut due = last + dns.refresh;
    loop {
        let scheduled = tokio::select! {
            () = tokio::time::sleep_until(due) => true,
            () = wake.notified() => {
                let soon = last + LOOKUP_GAP;
                tokio::time::sleep_until(soon.min(due)).await;
                due <= soon
            }
        };
        // Failures up to now are what this lookup answers.
        let _ = tokio::time::timeout(Duration::ZERO, wake.notified()).await;
        let answer = dns.lookup().await;
        last = Instant::now();
        if scheduled {
            due = last + dns.refresh;
        }
        let Some(zone) = zone.upgrade() else { return };
        let change = match answer {
            Ok(servers) => {
                zone.known.lock().clone_from(&servers);
                members.answer(&servers, scheduled)
            }
            // Not an answer: the servers there are stay.
            Err(_e) => {
                #[cfg(feature = "tracing")]
                tracing::warn!(error = %_e, "discovery failed, keeping the servers");
                continue;
            }
        };
        if change.joined.is_empty() && change.left.is_empty() {
            continue;
        }
        let mut asked = JoinSet::new();
        for addr in &change.joined {
            let node = zone.node(addr);
            asked.spawn(async move {
                let up = is_there(&node).await;
                (node, up)
            });
        }
        let mut nodes = Vec::new();
        for (node, up) in asked.join_all().await {
            if !up {
                #[cfg(feature = "tracing")]
                tracing::warn!(server = %node.addr, "a server joins down");
                node.drop_out(zone.common.failover);
            }
            nodes.push(node);
        }
        zone.replace(nodes, &change.left, None).await;
        // The zone may be up by that, or down.
        zone.common.news.notify_one();
        #[cfg(feature = "tracing")]
        tracing::info!(joined = ?change.joined, left = ?change.left, "servers changed");
    }
}

/// What a task returned. A joined task was not aborted (dropping
/// the set aborts the rest when a fan-out gives up early), so one fails to
/// return by a client panic, re-raised in the waiting caller, or as its runtime
/// is shutting down, and the connections with it.
pub(crate) fn joined<T>(result: std::result::Result<T, tokio::task::JoinError>) -> Result<T> {
    result.map_err(|e| match e.try_into_panic() {
        Ok(panic) => std::panic::resume_unwind(panic),
        Err(_) => Error::Closed,
    })
}
