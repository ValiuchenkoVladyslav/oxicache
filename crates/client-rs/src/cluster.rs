//! A cluster of independent servers, the way a memcached client uses one:
//! every key belongs to exactly one server, picked by consistent hashing
//! (the ring in `src/ring.rs`), and the servers know nothing of each other.
//! There is no replication and no data failover: a key that moves to
//! another server is cold there.

use std::cell::OnceCell;
use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::num::NonZeroU32;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, PoisonError, RwLock, Weak};
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use oxicache_wire::{self as wire, Op, Status};
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::sync::Notify;
use tokio::task::JoinSet;
use tokio::time::Instant;

use crate::cmd::{Decode, Pending, Via};
use crate::dns::{Answer, Dns, Members};
use crate::ring::Ring;
use crate::{Addr, Batch, Body, Client, Error, Expiry, Get, NodeAddr, Outcome, Result, Set, Tls};

/// What a cluster does with a server it cannot reach, as memcached
/// clients that eject hosts do: after `failures` connection failures in a
/// row (refused, reset, closed) the server is dropped from the ring, so its
/// keys go to the next server round, and `retry` later it is let back in.
/// One answer of any kind (a value, a miss, even a refusal) puts it back at
/// once and clears the count.
///
/// A failure is a connection that was lost or a connect attempt that
/// failed, not a call: the calls one lost connection fails together are
/// one failure between them.
///
/// There are no request timeouts: a server that accepts connections but
/// never answers fails nothing, so it is never dropped, and its calls wait
/// for as long as the connection stays open, which can be forever. Bound
/// calls with `tokio::time::timeout`, which leaves the connection in step (a dropped
/// call's answer is read and discarded) but is not a failure either: the
/// server stays in the ring. A write cut short so may still be applied.
///
/// Dropping a server moves its keys, and moves them back when it returns,
/// so a value written while it was out is not the one a later read finds:
/// an entry can go stale across an outage, the same trade memcached makes.
/// [`Cluster::connect_with`] takes `None` for clusters that would rather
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

/// One server of a cluster: its client, and what the failure policy knows
/// about it.
struct Node {
    /// The server's name on the ring: its `addr` unless it was given one.
    name: Box<str>,
    /// Its canonical `host:port`.
    addr: Box<str>,
    client: Client,
    /// The client's [`setbacks`](Client::setbacks) count as of the last
    /// failure counted, so that the other calls that failed with it are
    /// not counted again.
    counted: AtomicU64,
    /// Failures since the last answer and, when the server is dropped, the
    /// millisecond after the cluster's epoch it may be tried again. One
    /// word, so an answering call and a failing call cannot interleave into
    /// "dropped, with a clear count", which no later answer would clear.
    health: AtomicU64,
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
    fn is_up(&self, now: impl FnOnce() -> u64) -> bool {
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
/// client behind it is dead, so this server is out until it is replaced.
fn unreachable(e: &Error) -> bool {
    matches!(
        e,
        Error::Io(_)
            | Error::Closed
            | Error::InvalidStatus(_)
            | Error::Status {
                status: Status::Unauthorized,
                ..
            }
    )
}

/// How to connect to a server, the same for every one of a cluster.
struct Dial {
    tls: Option<Tls>,
    token: Bytes,
    keepalive: Duration,
}

impl Dial {
    fn new(tls: Option<Tls>, token: impl AsRef<[u8]>, keepalive: Duration) -> Self {
        assert!(!keepalive.is_zero(), "a zero keepalive would ping non-stop");
        Self {
            tls,
            token: Bytes::copy_from_slice(token.as_ref()),
            keepalive,
        }
    }

    /// The server `name` at `at` (canonical), not connected yet.
    fn node(&self, name: &str, at: &str) -> Arc<Node> {
        Arc::new(Node {
            name: name.into(),
            addr: at.into(),
            client: Client::lazy(
                addr(at),
                self.tls.clone(),
                self.token.clone(),
                self.keepalive,
            ),
            counted: AtomicU64::new(0),
            health: AtomicU64::new(HEALTHY),
        })
    }
}

/// A set of servers and the ring over them. Never changed, only replaced as
/// a whole; a call keeps the servers it started with, and so their
/// connections, until it is answered.
struct View {
    nodes: Box<[Arc<Node>]>,
    ring: Ring,
}

impl View {
    fn new(nodes: Vec<Arc<Node>>) -> Self {
        let names: Vec<&str> = nodes.iter().map(|n| &*n.name).collect();
        let ring = Ring::new(&names);
        Self {
            nodes: nodes.into(),
            ring,
        }
    }

    /// Which server owns `key` right now. `now` is called only when a
    /// server in the way has been dropped, so routing over healthy servers
    /// never reads the clock.
    fn index(&self, key: &[u8], now: &impl Fn() -> u64) -> usize {
        if self.nodes.len() == 1 {
            return 0;
        }
        self.ring.locate(key, |i| self.nodes[i].is_up(now))
    }
}

struct Inner {
    /// Replaced when discovery finds other servers; see [`View`].
    view: RwLock<Arc<View>>,
    failover: Option<Failover>,
    /// What `down_until` counts milliseconds from.
    epoch: Instant,
    /// Told when a server is dropped, and when the cluster is: what
    /// [`watch`] waits on between lookups, if anything does.
    wake: Arc<Notify>,
}

impl Inner {
    fn now(&self) -> u64 {
        self.epoch.elapsed().as_millis() as u64
    }

    fn view(&self) -> Arc<View> {
        self.view
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// The server that owns `key` right now.
    fn pick(&self, key: &[u8]) -> Arc<Node> {
        let view = self.view.read().unwrap_or_else(PoisonError::into_inner);
        view.nodes[view.index(key, &|| self.now())].clone()
    }

    /// Feed one call's outcome to the failure policy.
    fn note<T>(&self, node: &Node, result: &Result<T>) {
        match result {
            Err(e) if unreachable(e) => {
                if node.new_setback() && node.failed(self.failover, self.now()) {
                    self.wake.notify_one();
                }
            }
            // Refused here, unsent: it says nothing about the server.
            Err(Error::RequestTooLarge(_)) => {}
            _ => node.answered(),
        }
    }

    /// Put `joined` on the ring and take the servers named in `left` off
    /// it; the others keep their connection and their health. One in both
    /// is replaced: it moved, or its client was dead.
    fn swap(&self, joined: Vec<Arc<Node>>, left: &BTreeSet<String>) {
        // Only `watch` replaces the view, so it is still this one below.
        let mut nodes: Vec<_> = self
            .view()
            .nodes
            .iter()
            .filter(|n| !left.contains(&*n.name))
            .cloned()
            .collect();
        nodes.extend(joined);
        let view = Arc::new(View::new(nodes));
        *self.view.write().unwrap_or_else(PoisonError::into_inner) = view;
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.wake.notify_one();
    }
}

/// The least time between two lookups when failing servers ask for them;
/// a second failure within it waits for its end.
const LOOKUP_GAP: Duration = Duration::from_secs(5);
/// How long a server that DNS added may take to answer a ping before it
/// goes on the ring as one that is down.
const JOIN_TIMEOUT: Duration = Duration::from_secs(2);

/// Look `dns` up again `refresh` after the last scheduled lookup, and
/// sooner when a server is dropped, and keep the ring at what [`Members`]
/// makes of the answers after `first`. Ends once the cluster is gone.
async fn watch(inner: Weak<Inner>, wake: Arc<Notify>, mut dns: Dns, dial: Dial, first: Answer) {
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
        // A refused token, say, kills a client for good, but the server may
        // be another by now: it leaves and joins anew.
        {
            let Some(inner) = inner.upgrade() else { return };
            for node in &inner.view().nodes {
                if node.client.is_dead() && change.left.insert(node.name.to_string()) {
                    change
                        .joined
                        .push((node.name.to_string(), node.addr.to_string()));
                }
            }
        }
        if change.joined.is_empty() && change.left.is_empty() {
            continue;
        }
        let mut pings = JoinSet::new();
        for (name, at) in &change.joined {
            let node = dial.node(name, at);
            pings.spawn(async move {
                let ping = tokio::time::timeout(JOIN_TIMEOUT, node.client.ping()).await;
                let up = matches!(ping, Ok(Ok(())));
                #[cfg(feature = "tracing")]
                if !up {
                    tracing::warn!(server = %node.name, ?ping, "a server joins down");
                }
                (node, up)
            });
        }
        let joined = pings.join_all().await;
        let Some(inner) = inner.upgrade() else { return };
        for (node, _) in joined.iter().filter(|(_, up)| !up) {
            node.start_down(inner.failover, inner.now());
        }
        inner.swap(joined.into_iter().map(|(n, _)| n).collect(), &change.left);
        #[cfg(feature = "tracing")]
        tracing::info!(joined = ?change.joined, left = ?change.left, "servers changed");
    }
}

/// A set of servers with the keyspace spread over them: `get`, `set`,
/// `del`, `getdel`, `expire`, `persist`, `ttl` and `batch` as on a [`Client`], each key going to the server the
/// ring gives it.
///
/// Cheap to clone, shared by any number of tasks, one pipelined connection
/// per server. Every client of one cluster must be given the same servers
/// or they will not agree on where a key lives; [`discover`](Self::discover)
/// takes them from DNS and follows it. A server is `ip:port`,
/// `[ipv6]:port` or `host:port`, and is hashed in canonical form (lowercase,
/// IPv6 as RFC 5952 writes it, no leading zeros in the port; see
/// `ring.rs`), so `[2001:DB8:0:0::1]:4433` and `[2001:db8::1]:4433`, or
/// `Cache-A.:4433` and `cache-a:4433`, are one server, here and in the
/// TypeScript client. Forms parsers disagree on (`127.1`, `010.0.0.1`, zone
/// IDs) are refused. A host name is looked up again on every reconnect, so
/// a server that moves to a new address is followed; it is never resolved
/// to name it, so the ring does not move with DNS. A [`SocketAddr`] is
/// taken too.
///
/// Clients that reach the servers at different ports or host names, such as
/// TypeScript ones over HTTP, build different rings from such a list. Give
/// the servers names then, the same in every client, as
/// `("cache-0", "10.0.0.1:4433")`: see [`NodeAddr`].
///
/// ```ignore
/// let c = Cluster::connect(["10.0.0.1:4433", "cache-b:4433"], "s3cret").await?;
/// c.set("user:7", &user).await?;
/// let user = c.get::<User>("user:7").await?;
/// ```
///
/// The [`Failover`] policy drops a server that cannot be reached (but not
/// one that accepts and stays silent) and its keys move on: the call that
/// hits the failure gets the error, later ones go to
/// the new server, where those keys start cold.
#[derive(Clone)]
pub struct Cluster {
    inner: Arc<Inner>,
}

impl Cluster {
    /// Connect to every server and authenticate with `token`. Servers that
    /// are down are dropped from the ring and retried by the [`Failover`]
    /// policy, but a refused token (or a server that does not speak the
    /// protocol) fails here, and so does having no server up at all. A
    /// server that accepts but never answers holds this up; see
    /// [`Failover`].
    ///
    /// A server that is not `host:port` is an [`Error::Io`] of kind
    /// `InvalidInput`, before anything is connected.
    ///
    /// Panics if `servers` is empty or has the same name or address twice.
    pub async fn connect(
        servers: impl IntoIterator<Item = impl Into<NodeAddr>>,
        token: impl AsRef<[u8]>,
    ) -> Result<Self> {
        Self::connect_with(
            servers,
            None,
            token,
            Some(Failover::default()),
            wire::KEEPALIVE,
        )
        .await
    }

    /// [`connect`](Self::connect) over TLS: every server is checked
    /// against `tls`, as [`Client::connect_tls`] checks one.
    ///
    /// Every server is checked against the one `tls.server_name`, so their
    /// certificates must all be issued for it (or carry every name).
    pub async fn connect_tls(
        servers: impl IntoIterator<Item = impl Into<NodeAddr>>,
        tls: Tls,
        token: impl AsRef<[u8]>,
    ) -> Result<Self> {
        Self::connect_with(
            servers,
            Some(tls),
            token,
            Some(Failover::default()),
            wire::KEEPALIVE,
        )
        .await
    }

    /// [`connect`](Self::connect) with a failure policy of your own, or
    /// `None` to keep every server in the ring however it behaves: a key
    /// then always goes to its own server and a failure is the call's
    /// error, never a move. `keepalive` is [`Client::connect_with`]'s.
    ///
    /// Panics, as [`connect`](Self::connect) does, and also if
    /// `keepalive` is zero, which would ping non-stop.
    pub async fn connect_with(
        servers: impl IntoIterator<Item = impl Into<NodeAddr>>,
        tls: Option<Tls>,
        token: impl AsRef<[u8]>,
        failover: Option<Failover>,
        keepalive: Duration,
    ) -> Result<Self> {
        let cluster = Self::unopened(servers, tls, token, failover, keepalive)?;
        cluster.open().await?;
        Ok(cluster)
    }

    /// Connect to the servers `dns` names, as [`connect`](Self::connect)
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
        Self::discover_with(dns, None, token, Some(Failover::default()), wire::KEEPALIVE).await
    }

    /// [`discover`](Self::discover) with [`connect_with`](Self::connect_with)'s
    /// options. Without a [`Failover`] policy no server is ever dropped, and
    /// every connection failure looks the name up again.
    ///
    /// Panics if `keepalive` is zero.
    pub async fn discover_with(
        mut dns: Dns,
        tls: Option<Tls>,
        token: impl AsRef<[u8]>,
        failover: Option<Failover>,
        keepalive: Duration,
    ) -> Result<Self> {
        let dial = Dial::new(tls, token, keepalive);
        let answer = dns.lookup().await?;
        let cluster = Self::of(&answer.servers, &dial, failover);
        cluster.open().await?;
        tokio::spawn(watch(
            Arc::downgrade(&cluster.inner),
            cluster.inner.wake.clone(),
            dns,
            dial,
            answer,
        ));
        Ok(cluster)
    }

    /// The cluster `servers` describe, with nothing connected yet.
    fn unopened(
        servers: impl IntoIterator<Item = impl Into<NodeAddr>>,
        tls: Option<Tls>,
        token: impl AsRef<[u8]>,
        failover: Option<Failover>,
        keepalive: Duration,
    ) -> Result<Self> {
        let servers = servers
            .into_iter()
            .map(|s| {
                s.into().resolve().map_err(|why| {
                    Error::Io(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        format!("cluster server {why}"),
                    ))
                })
            })
            .collect::<Result<Vec<_>>>()?;
        assert!(!servers.is_empty(), "a cluster needs at least one server");
        // Two servers with one name (two spellings of one address, say)
        // would sit on top of each other on the ring, and one server with
        // two names would get two shares.
        let names: BTreeSet<_> = servers.iter().map(|(name, _)| name).collect();
        let addrs: BTreeSet<_> = servers.iter().map(|(_, addr)| addr).collect();
        assert!(
            names.len() == servers.len() && addrs.len() == servers.len(),
            "duplicate server in a cluster"
        );
        Ok(Self::of(
            servers.iter().map(|(name, addr)| (name, addr)),
            &Dial::new(tls, token, keepalive),
            failover,
        ))
    }

    /// The cluster of `servers`, names and canonical addresses: each once,
    /// at least one.
    fn of<'a>(
        servers: impl IntoIterator<Item = (&'a String, &'a String)>,
        dial: &Dial,
        failover: Option<Failover>,
    ) -> Self {
        let nodes = servers
            .into_iter()
            .map(|(name, addr)| dial.node(name, addr))
            .collect();
        Self {
            inner: Arc::new(Inner {
                view: RwLock::new(Arc::new(View::new(nodes))),
                failover,
                epoch: Instant::now(),
                wake: Arc::default(),
            }),
        }
    }

    /// Connect every server at once. One that is already known to be down
    /// starts out of the ring rather than costing the first keys that hash
    /// to it a timeout.
    async fn open(&self) -> Result<()> {
        let inner = &self.inner;
        let view = inner.view();
        let mut tasks = ping_all(&view);
        let mut first: Option<Error> = None;
        let mut up = 0;
        while let Some(joined_result) = tasks.join_next().await {
            let (i, result) = joined(joined_result);
            match result {
                Ok(()) => up += 1,
                // A token this server refuses is not weather: every server
                // of a cluster shares one, so the cluster is misconfigured.
                Err(e) if matches!(e, Error::Status { .. } | Error::InvalidStatus(_)) => {
                    return Err(e);
                }
                Err(e) => {
                    view.nodes[i].start_down(inner.failover, inner.now());
                    first.get_or_insert(e);
                }
            }
        }
        match first {
            // Nothing to spread keys over is not a cluster; the caller
            // hears why rather than getting one that fails every call.
            Some(e) if up == 0 => Err(e),
            _ => Ok(()),
        }
    }

    /// Which server holds `key` right now, by name: its own,
    /// or the one that took it over while that server is out of the ring.
    pub fn node_for(&self, key: impl AsRef<[u8]>) -> String {
        self.inner.pick(key.as_ref()).name.to_string()
    }

    /// The servers in the ring right now, named and ordered as they were
    /// given (or found by [`discover`](Self::discover)); the ones dropped
    /// after failing are missing until they are retried.
    pub fn live(&self) -> Vec<String> {
        let now = self.inner.now();
        self.inner
            .view()
            .nodes
            .iter()
            .filter(|n| n.is_up(|| now))
            .map(|n| n.name.to_string())
            .collect()
    }

    /// One request to the server that owns `key`, its outcome fed to the
    /// failure policy.
    pub(crate) fn send<'a, T: 'a>(
        &'a self,
        key: &[u8],
        op: Op,
        body: Body,
        decode: Decode<T>,
    ) -> Pending<'a, T> {
        let inner = &*self.inner;
        let node = inner.pick(key);
        Box::pin(async move {
            let result = node
                .client
                .call(op, body)
                .await
                .and_then(|(status, body)| decode(status, body));
            inner.note(&node, &result);
            result
        })
    }

    /// `call` on the server that owns `key`, its outcome fed to the failure
    /// policy.
    async fn routed<T>(
        &self,
        key: &[u8],
        call: impl AsyncFnOnce(&Client) -> Result<T>,
    ) -> Result<T> {
        let node = self.inner.pick(key);
        let result = call(&node.client).await;
        self.inner.note(&node, &result);
        result
    }

    /// A GET of `key` on the server that owns it; see [`Client::get`].
    pub fn get<V: DeserializeOwned>(&self, key: impl AsRef<[u8]>) -> Get<'_, V> {
        Get::new(Via::Cluster(self), key.as_ref())
    }

    /// A SET of `value` under `key` on the server that owns it; see
    /// [`Client::set`].
    pub fn set<K: AsRef<[u8]>, V: Serialize>(&self, key: K, value: V) -> Set<'_, K, V> {
        Set::new(Via::Cluster(self), key, value)
    }

    /// Remove `key`; whether there was anything to remove.
    pub async fn del(&self, key: impl AsRef<[u8]>) -> Result<bool> {
        let key = key.as_ref();
        self.routed(key, async |c| c.del(key).await).await
    }

    /// Remove `key` and return the value it held, as [`Client::getdel`]
    /// does.
    pub async fn getdel<V: DeserializeOwned>(&self, key: impl AsRef<[u8]>) -> Result<Option<V>> {
        let key = key.as_ref();
        self.routed(key, async |c| c.getdel(key).await).await
    }

    /// Give `key` a TTL of `ttl`, as [`Client::expire`] does.
    pub async fn expire(&self, key: impl AsRef<[u8]>, ttl: Duration) -> Result<bool> {
        let key = key.as_ref();
        self.routed(key, async |c| c.expire(key, ttl).await).await
    }

    /// Take the TTL off `key`, as [`Client::persist`] does.
    pub async fn persist(&self, key: impl AsRef<[u8]>) -> Result<bool> {
        let key = key.as_ref();
        self.routed(key, async |c| c.persist(key).await).await
    }

    /// When `key` expires, as [`Client::ttl`] answers.
    pub async fn ttl(&self, key: impl AsRef<[u8]>) -> Result<Option<Expiry>> {
        let key = key.as_ref();
        self.routed(key, async |c| c.ttl(key).await).await
    }

    /// Round-trip an empty request to every server, dropped ones included:
    /// the way to find out a server is back before its retry is due. Waits
    /// for every server; the first failure to come back is the error.
    pub async fn ping(&self) -> Result<()> {
        let inner = &self.inner;
        let view = inner.view();
        let mut tasks = ping_all(&view);
        let mut first = None;
        while let Some(joined_result) = tasks.join_next().await {
            let (i, result) = joined(joined_result);
            inner.note(&view.nodes[i], &result);
            if let Err(e) = result {
                first.get_or_insert(e);
            }
        }
        first.map_or(Ok(()), Err)
    }

    /// Send every item of `batch` to the server that owns its key (one
    /// request per server, all at once) and answer each slot in build order,
    /// as [`Client::batch`] does.
    ///
    /// Every server is waited for, and the call fails if any request does.
    /// That is all-or-nothing about the servers, not the writes: those that
    /// answered have applied their share. An empty batch asks nobody.
    pub async fn batch(&self, batch: Batch) -> Result<Outcome> {
        let n = batch.len();
        if n > wire::MAX_ITEMS {
            return Err(Error::TooManyItems(n));
        }
        let inner = &self.inner;
        let view = inner.view();
        let body = batch.enc.finish();
        // Where every item goes, before anything is re-encoded: a batch
        // whose keys all land on one server is sent exactly as it was built.
        // One clock reading serves the whole batch, taken only if some
        // server is out of the ring; it lives in this block so that the
        // cell (not `Sync`) is gone before the first await and the future
        // stays `Send`.
        let (route, split) = {
            let clock = OnceCell::new();
            let now = || *clock.get_or_init(|| inner.now());
            let mut route: Vec<u32> = Vec::with_capacity(n);
            let mut split = false;
            for (op, item) in wire::frames(&body)? {
                // An item that does not parse routes by its whole body, so
                // that the server it lands on refuses it.
                let key = wire::key_of(op, item);
                let at = view.index(key, &now) as u32;
                split |= route.first().is_some_and(|&first| first != at);
                route.push(at);
            }
            (route, split)
        };
        let Some(&only) = route.first() else {
            return Ok(Outcome {
                body: Bytes::new(),
                index: Box::new([]),
            });
        };
        if !split {
            let node = &view.nodes[only as usize];
            let result = node.client.batch_body(body, n).await;
            inner.note(node, &result);
            return result;
        }
        let mut groups: Box<[Option<Group>]> = view.nodes.iter().map(|_| None).collect();
        for ((op, item), (i, &at)) in wire::frames(&body)?.zip(route.iter().enumerate()) {
            let group = groups[at as usize].get_or_insert_default();
            group.enc.push(op, item);
            group.items.push(i as u32);
        }
        let mut tasks = JoinSet::new();
        for (at, group) in groups.iter_mut().enumerate() {
            let Some(group) = group.take() else { continue };
            let client = view.nodes[at].client.clone();
            let items = group.items;
            let body = group.enc.finish();
            tasks.spawn(async move { (at, items, client.call(Op::Batch, body).await) });
        }
        // Replies land out of order and are copied into one buffer the
        // outcome indexes, so slots read as if one server had answered. Every
        // server is waited for even after one fails: each is applying its
        // share, and each outcome feeds the failure policy.
        let mut index = vec![(Status::Ok as u8, 0u32, 0u32); n].into_boxed_slice();
        let mut merged = BytesMut::new();
        let mut failure = None;
        while let Some(joined_result) = tasks.join_next().await {
            let (at, items, result) = joined(joined_result);
            let node = &view.nodes[at];
            inner.note(node, &result);
            if let Err(e) =
                result.and_then(|(_, replies)| merge(&mut merged, &mut index, &items, replies))
            {
                failure.get_or_insert(e);
            }
        }
        match failure {
            Some(e) => Err(e),
            None => Ok(Outcome {
                body: merged.freeze(),
                index,
            }),
        }
    }
}

/// A ping to every server at once, each answer tagged with its node.
fn ping_all(view: &View) -> JoinSet<(usize, Result<()>)> {
    let mut tasks = JoinSet::new();
    for (i, node) in view.nodes.iter().enumerate() {
        let client = node.client.clone();
        tasks.spawn(async move { (i, client.ping().await) });
    }
    tasks
}

/// Copy one server's replies into the merged body and record where each of
/// them landed, under the batch positions in `items`.
fn merge(
    merged: &mut BytesMut,
    index: &mut [(u8, u32, u32)],
    items: &[u32],
    replies: Bytes,
) -> Result<()> {
    // One server's answers are at most a frame, but several servers'
    // together could pass what an offset into the merged buffer holds.
    let total = merged.len() + replies.len();
    if total > u32::MAX as usize {
        return Err(Error::ResponseTooLarge(total));
    }
    merged.reserve(replies.len());
    let replies = wire::frames(&replies)?;
    if replies.len() != items.len() {
        return Err(Error::Count {
            expected: items.len(),
            got: replies.len(),
        });
    }
    for ((status, body), &i) in replies.zip(items.iter()) {
        index[i as usize] = (status, merged.len() as u32, body.len() as u32);
        merged.put_slice(body);
    }
    Ok(())
}

impl std::fmt::Debug for Cluster {
    /// The servers, each with the shape it is in: `10.0.0.1:4433 up`, or
    /// `down` for one the failure policy has dropped from the ring.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let now = self.inner.now();
        f.debug_list()
            .entries(
                self.inner
                    .view()
                    .nodes
                    .iter()
                    .map(|n| format!("{} {}", n.name, if n.is_up(|| now) { "up" } else { "down" })),
            )
            .finish()
    }
}

/// Where the client for the server at `name`, a canonical `host:port`,
/// connects. A socket
/// address is parsed once; anything else is a host name, resolved on every
/// connect.
fn addr(name: &str) -> Addr {
    match name.parse::<SocketAddr>() {
        Ok(addr) => Addr::Ip(addr),
        Err(_) => Addr::Name(name.into()),
    }
}

/// The share of a batch that goes to one server, and where in the batch
/// its items came from.
#[derive(Default)]
struct Group {
    enc: wire::BatchEncoder,
    items: Vec<u32>,
}

/// What a fan-out task returned. A joined task was not aborted (dropping
/// the set aborts the rest when a fan-out gives up early), so the only way
/// one fails to return is a client panic, re-raised in the waiting caller.
fn joined<T>(result: std::result::Result<T, tokio::task::JoinError>) -> T {
    result.unwrap_or_else(|e| std::panic::resume_unwind(e.into_panic()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ring::canonical;

    /// Callers spawn these; a `!Sync` local held across an await would
    /// break that without failing anything else.
    /// A name that is not `host:port`, or that parsers would read
    /// differently, is refused before anything connects; two spellings of
    /// one server are one server. The rules are `ring::canonical`'s.
    #[test]
    fn names_are_refused_or_canonical() {
        let c = |names: &[&str]| Cluster::unopened(names, None, "t", None, wire::KEEPALIVE);
        for bad in ["cache-a", "::1:4433", "127.1:4433", "[::1%eth0]:4433"] {
            assert!(
                matches!(c(&[bad]), Err(Error::Io(e)) if e.kind() == std::io::ErrorKind::InvalidInput),
                "{bad}"
            );
        }
        let ok = c(&["[2001:DB8:0:0::1]:4433", "Cache-A.:04433"]).unwrap();
        assert_eq!(ok.live(), ["[2001:db8::1]:4433", "cache-a:4433"]);
    }

    /// The name places the keys, the address only says where to connect.
    #[test]
    fn a_named_server_keeps_its_keys_at_any_address() {
        let c = |servers: [(&str, &str); 2]| {
            Cluster::unopened(servers, None, "t", None, wire::KEEPALIVE)
        };
        let a = c([("Cache-0", "10.0.0.1:4433"), ("кеш", "10.0.0.2:4433")]).unwrap();
        let b = c([("кеш", "b.example:443"), ("Cache-0", "a.example:80")]).unwrap();
        assert_eq!(a.live(), ["Cache-0", "кеш"], "as given, not canonical");
        assert_eq!(&*b.inner.view().nodes[0].addr, "b.example:443");
        for i in 0..1000 {
            let key = format!("key:{i}");
            assert_eq!(a.node_for(&key), b.node_for(&key), "{key}");
        }
        for bad in [("", "10.0.0.1:4433"), ("a", "cache-a")] {
            assert!(
                matches!(c([bad, ("b", "b:1")]), Err(Error::Io(e)) if e.kind() == std::io::ErrorKind::InvalidInput),
                "{bad:?}"
            );
        }
    }

    #[test]
    #[should_panic(expected = "duplicate server")]
    fn two_servers_with_one_name_are_a_duplicate() {
        let servers = [("a", "10.0.0.1:4433"), ("a", "10.0.0.2:4433")];
        let _ = Cluster::unopened(servers, None, "t", None, wire::KEEPALIVE);
    }

    #[test]
    #[should_panic(expected = "duplicate server")]
    fn one_server_with_two_names_is_a_duplicate() {
        let servers = [("a", "10.0.0.1:4433"), ("b", "10.0.0.1:4433")];
        let _ = Cluster::unopened(servers, None, "t", None, wire::KEEPALIVE);
    }

    #[test]
    #[should_panic(expected = "duplicate server")]
    fn two_spellings_of_one_server_are_a_duplicate() {
        let _ = Cluster::unopened(
            ["[2001:db8::1]:4433", "[2001:DB8:0:0::1]:4433"],
            None,
            "t",
            None,
            wire::KEEPALIVE,
        );
    }

    /// Socket addresses are parsed once; host names are kept to be looked
    /// up.
    #[test]
    fn names_connect_where_they_say() {
        assert!(matches!(
            addr("[2001:db8::1]:4433"),
            Addr::Ip(a) if a == "[2001:DB8:0:0::1]:4433".parse().unwrap()
        ));
        assert!(matches!(
            addr("[::ffff:102:304]:1"),
            Addr::Ip(a) if a == "[::ffff:1.2.3.4]:1".parse().unwrap()
        ));
        assert!(matches!(addr("cache-a:4433"), Addr::Name(n) if &*n == "cache-a:4433"));
    }

    /// A cluster routes by its servers' canonical names, so it lands every
    /// key of `testdata/ring.tsv` where the fixture (and so the TypeScript
    /// client) says: host names and addresses written in non-canonical form
    /// included, with and without a server down.
    #[test]
    fn a_cluster_routes_as_the_shared_fixture_says() {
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
        assert!(nodes.contains(&"cache-a:4433"), "a host name");
        assert!(
            nodes.contains(&"[2001:DB8:0:0::1]:4433"),
            "an IPv6 address as nobody prints it"
        );
        let canon: Vec<String> = nodes.iter().map(|n| canonical(n).unwrap()).collect();
        let policy = Failover {
            failures: NonZeroU32::new(1).unwrap(),
            retry: Duration::from_secs(3600),
        };
        let c = Cluster::unopened(&nodes, None, "t", Some(policy), wire::KEEPALIVE).unwrap();
        assert_eq!(c.live(), canon, "named canonically, in order");
        let routes = field("route");
        assert!(!routes.is_empty());
        for r in &routes {
            assert_eq!(c.node_for(r[0]), r[1], "{}", r[0]);
        }
        let down = field("down")[0][0];
        let i = canon.iter().position(|n| n == down).unwrap();
        c.inner.view().nodes[i].drop_out(policy, c.inner.now());
        for r in field("route-down") {
            assert_eq!(c.node_for(r[0]), r[1], "{} with {down} down", r[0]);
        }
    }

    /// Two spellings of one address are one name, and so one ring.
    #[test]
    fn spellings_of_an_address_hash_the_same() {
        let written = ["10.0.0.1:4433", "[2001:DB8:0:0::1]:4433", "Cache-A.:04433"];
        let printed = ["10.0.0.1:4433", "[2001:db8::1]:4433", "cache-a:4433"];
        let c =
            |names: &[&str]| Cluster::unopened(names, None, "t", None, wire::KEEPALIVE).unwrap();
        let (a, b) = (c(&written), c(&printed));
        for i in 0..1000 {
            let key = format!("key:{i}");
            assert_eq!(a.node_for(&key), b.node_for(&key), "{key}");
        }
    }

    /// A name that is not `host:port` is refused before anything is
    /// connected, rather than failing every call as a server that is down.
    #[test]
    fn a_malformed_server_is_refused() {
        let err = Cluster::unopened(
            ["10.0.0.1:4433", "cache-a"],
            None,
            "t",
            None,
            wire::KEEPALIVE,
        )
        .err()
        .unwrap();
        assert!(
            matches!(&err, Error::Io(e) if e.kind() == std::io::ErrorKind::InvalidInput),
            "{err:?}"
        );
    }

    #[allow(dead_code)]
    fn futures_are_send(c: &Cluster, b: Batch) {
        fn send<T: Send>(_: T) {}
        send(c.batch(b));
        send(c.get::<u64>(b"k"));
        send(c.set(b"k", 1u64));
    }

    fn node() -> Node {
        Node {
            name: "127.0.0.1:1".into(),
            addr: "127.0.0.1:1".into(),
            client: Client::lazy(addr("127.0.0.1:1"), None, Bytes::new(), wire::KEEPALIVE),
            counted: AtomicU64::new(0),
            health: AtomicU64::new(HEALTHY),
        }
    }

    /// A request refused before it is sent asked the server nothing, so it
    /// is not the answer that puts a dropped server back in the ring.
    #[tokio::test]
    async fn a_request_too_large_to_send_is_not_an_answer() {
        let policy = Failover::default();
        let c =
            Cluster::unopened(["127.0.0.1:1"], None, "t", Some(policy), wire::KEEPALIVE).unwrap();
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
