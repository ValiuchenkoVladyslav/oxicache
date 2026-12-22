//! DNS as the source of a cluster's servers: what is looked up ([`Dns`]),
//! and which servers an answer adds to the ring or takes off it
//! ([`Members`]). [`Cluster::discover`](crate::Cluster::discover) puts the
//! two on a timer.
//!
//! The TypeScript client's `src/dns.ts` and `src/discovery.ts` follow the
//! same rules, so that clients of one cluster end up with one ring.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::io;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use crate::Addr;

/// How often a name is looked up when nothing else says.
const REFRESH: Duration = Duration::from_secs(30);
/// Scheduled answers in a row a server has to be missing from to go.
const REMOVE_AFTER: NonZeroU32 = NonZeroU32::new(3).expect("3 is not zero");
/// The longest interval kept: [`Dns::refresh`] takes any, and one that no
/// clock can add would be a panic.
const REFRESH_MAX: Duration = Duration::from_secs(365 * 24 * 3600);
/// The longest interval a record's TTL sets; [`REFRESH`] is the shortest,
/// since a server missing from a few answers a few seconds apart may only be
/// restarting.
#[cfg(feature = "dns")]
const TTL_MAX: Duration = Duration::from_secs(300);

/// A DNS name whose records are the servers of a cluster, for
/// [`Cluster::discover`](crate::Cluster::discover).
///
/// `Dns::srv` (with the `dns` feature) is the one for a cluster. An SRV
/// record names a host and a port, and the host is the server's name on
/// the ring, so clients that look up another port of the same servers agree
/// with this one, and a server that comes back on another address keeps its
/// keys: on Kubernetes, a StatefulSet's pods behind a headless Service.
/// [`Dns::host`] reads address records, where a server is its address and
/// one that comes back on another is another server, with other keys: for a
/// single server or a quick setup.
///
/// An answer is trusted with care. A server that appears in one joins the
/// ring at once, while one that disappears goes only after it was missing
/// from [`remove_after`](Self::remove_after) scheduled answers in a row,
/// and an answer that is empty, or a lookup that fails, changes nothing.
#[derive(Clone, Debug)]
pub struct Dns {
    source: Source,
    name_by: NameBy,
    refresh: Option<Duration>,
    pub(crate) remove_after: NonZeroU32,
}

/// What [`Dns::name_by`] was given.
#[derive(Clone)]
struct NameBy(Arc<NameFn>);

type NameFn = dyn Fn(&str, u16) -> String + Send + Sync;

impl fmt::Debug for NameBy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("NameBy")
    }
}

/// The servers of a cluster: the address of each, by name.
pub(crate) type Servers = BTreeMap<String, Addr>;

#[derive(Clone, Debug)]
enum Source {
    Host {
        name: Box<str>,
        port: u16,
        /// Whether it has had IPv4 addresses; see [`host`].
        v4: bool,
    },
    #[cfg(feature = "dns")]
    Srv {
        name: Box<str>,
        /// Asked instead of the system's name servers.
        nameserver: Option<std::net::SocketAddr>,
    },
}

/// What a lookup answered.
pub(crate) struct Answer {
    /// The servers; never empty.
    pub(crate) servers: Servers,
    /// How long until the next scheduled lookup.
    pub(crate) refresh: Duration,
}

impl Dns {
    /// The servers at the addresses `name` has, all on `port`: its A
    /// records, or its AAAA records if it has none, since a server with
    /// both would otherwise be two. Looked up by the system resolver
    /// (hosts file and search list included), which does not say how long
    /// an answer is good for: every 30 s unless [`refresh`](Self::refresh)
    /// says otherwise.
    ///
    /// The system resolver may leave out the A records when it failed to get
    /// them, so once the name has had some, an answer without any is taken
    /// for a failed lookup. The first answer cannot be told apart so.
    pub fn host(name: impl Into<String>, port: u16) -> Self {
        Self::new(Source::Host {
            name: name.into().into(),
            port,
            v4: false,
        })
    }

    /// The servers the SRV records of `name` list, such as
    /// `_oxicache._tcp.cache.prod.svc.cluster.local`, a full name (the
    /// search list is not applied). Priorities and weights are ignored:
    /// every client has to put the same servers on its ring, each for an
    /// equal share. Looked up again when the records' TTL is over (held
    /// between 30 s and 5 min) unless [`refresh`](Self::refresh) says when.
    /// The TypeScript client does not see the TTL: give both the same
    /// interval if they share a cluster.
    #[cfg(feature = "dns")]
    pub fn srv(name: impl Into<String>) -> Self {
        Self::new(Source::Srv {
            name: name.into().into(),
            nameserver: None,
        })
    }

    fn new(source: Source) -> Self {
        Self {
            source,
            name_by: NameBy(Arc::new(|host, _| host.into())),
            refresh: None,
            remove_after: REMOVE_AFTER,
        }
    }

    /// Call the server at a host (a name in lowercase, without a trailing dot,
    /// or an IP address) and port what `name` returns, instead of just the host: for servers
    /// that share a host, or that other clients know by another host name.
    /// A server that is at
    /// another address in a later answer keeps its place on the ring, and
    /// two servers given one name are a failed lookup. The TypeScript
    /// client's `nameBy`.
    #[must_use]
    pub fn name_by(mut self, name: impl Fn(&str, u16) -> String + Send + Sync + 'static) -> Self {
        self.name_by = NameBy(Arc::new(name));
        self
    }

    /// Look the name up every `interval`, a year at most.
    ///
    /// Panics if `interval` is zero, which would look it up non-stop.
    #[must_use]
    pub fn refresh(mut self, interval: Duration) -> Self {
        assert!(!interval.is_zero(), "a zero refresh would look up non-stop");
        self.refresh = Some(interval.min(REFRESH_MAX));
        self
    }

    /// Take a server off the ring once it was missing from this many
    /// scheduled answers in a row (3 by default). A lookup that failed is
    /// not an answer, and one made because a server failed does not count.
    #[must_use]
    pub fn remove_after(mut self, answers: NonZeroU32) -> Self {
        self.remove_after = answers;
        self
    }

    /// Ask the name server at `addr` rather than the system's. For tests.
    #[cfg(feature = "dns")]
    #[doc(hidden)]
    #[must_use]
    pub fn nameserver(mut self, addr: std::net::SocketAddr) -> Self {
        if let Source::Srv { nameserver, .. } = &mut self.source {
            *nameserver = Some(addr);
        }
        self
    }

    /// Look the name up once. No servers is an error, as is one with a name
    /// the ring refuses.
    pub(crate) async fn lookup(&mut self) -> io::Result<Answer> {
        let (name, found) = match &mut self.source {
            Source::Host { name, port, v4 } => {
                let found = host(name, *port, v4).await;
                (&*name, found)
            }
            #[cfg(feature = "dns")]
            Source::Srv { name, nameserver } => (&*name, srv(name, *nameserver).await),
        };
        found
            .and_then(|(servers, ttl)| {
                Ok(Answer {
                    servers: named(servers, &self.name_by)?,
                    refresh: self.refresh.or(ttl).unwrap_or(REFRESH),
                })
            })
            .map_err(|e| io::Error::new(e.kind(), format!("dns lookup of {name}: {e}")))
    }
}

/// `servers`, of which there has to be one, by name.
fn named(servers: Vec<Host>, NameBy(name): &NameBy) -> io::Result<Servers> {
    if servers.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "no servers in the answer",
        ));
    }
    let invalid = |why: String| io::Error::new(io::ErrorKind::InvalidData, why);
    let mut found = Servers::new();
    for (host, port, addr) in servers {
        let name = name(&host, port);
        if name.is_empty() {
            return Err(invalid(format!("the server at {addr} has an empty name")));
        }
        if let Some(other) = found.get(&name)
            && *other != addr
        {
            return Err(invalid(format!(
                "{other} and {addr} are both named {name:?}; Dns::name_by can tell them apart"
            )));
        }
        found.insert(name, addr);
    }
    Ok(found)
}

/// The host an SRV record names, the one way every client writes it, since it
/// is what the server is called: DNS ignores case and may repeat the case of
/// whoever asked first, and resolvers differ about the trailing dot. The
/// TypeScript client's `hostName` does the same. IP addresses need no such
/// care: both clients' resolvers print them as RFC 5952 says.
#[cfg(feature = "dns")]
fn host_name(target: &str) -> String {
    target
        .strip_suffix('.')
        .unwrap_or(target)
        .to_ascii_lowercase()
}

/// A server a lookup found: its host, port, and address.
type Host = (String, u16, Addr);

/// The servers a lookup found, and how long the answer is good for if it
/// says.
type Found = (Vec<Host>, Option<Duration>);

/// The addresses of `name`. `had_v4` is whether an earlier answer had IPv4
/// ones: glibc answers with the AAAA records alone when the A query failed,
/// and taking those would put every server on the ring a second time.
async fn host(name: &str, port: u16, had_v4: &mut bool) -> io::Result<Found> {
    let (v4, v6): (Vec<_>, Vec<_>) = tokio::net::lookup_host((name, port))
        .await?
        .partition(|a| a.is_ipv4());
    if v4.is_empty() && *had_v4 {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "no IPv4 addresses, though it had some",
        ));
    }
    *had_v4 = !v4.is_empty();
    let addrs = if v4.is_empty() { v6 } else { v4 };
    let server = |a: std::net::SocketAddr| (a.ip().to_string(), a.port(), Addr::Ip(a));
    Ok((addrs.into_iter().map(server).collect(), None))
}

#[cfg(feature = "dns")]
async fn srv(name: &str, nameserver: Option<std::net::SocketAddr>) -> io::Result<Found> {
    use hickory_resolver::TokioResolver;
    use hickory_resolver::config::{NameServerConfig, ResolverConfig};
    use hickory_resolver::net::runtime::TokioRuntimeProvider;
    use hickory_resolver::proto::rr::{Name, RData};

    let mut full = Name::from_utf8(name)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;
    full.set_fqdn(true);
    // Built for every lookup: it is rare, a change of the system's name
    // servers is followed, and nothing is answered from a cache.
    let builder = match nameserver {
        None => TokioResolver::builder_tokio().map_err(io::Error::other)?,
        Some(addr) => {
            let mut server = NameServerConfig::udp_and_tcp(addr.ip());
            for c in &mut server.connections {
                c.port = addr.port();
            }
            TokioResolver::builder_with_config(
                ResolverConfig::from_name_servers(vec![server]),
                TokioRuntimeProvider::default(),
            )
        }
    };
    let answer = builder
        .build()
        .map_err(io::Error::other)?
        .srv_lookup(full)
        .await
        .map_err(io::Error::other)?;
    let ttl = answer
        .valid_until()
        .saturating_duration_since(std::time::Instant::now())
        .clamp(REFRESH, TTL_MAX);
    let servers = answer
        .answers()
        .iter()
        .filter_map(|record| match &record.data {
            // A target of "." says that the service is not there (RFC 2782).
            RData::SRV(srv) if !srv.target.is_root() => {
                let host = host_name(&srv.target.to_ascii());
                let addr = Addr::Name(format!("{host}:{}", srv.port).into());
                Some((host, srv.port, addr))
            }
            _ => None,
        })
        .collect();
    Ok((servers, Some(ttl)))
}

/// The servers on the ring, each with the scheduled answers in a row it has
/// been missing from.
pub(crate) struct Members {
    /// By name: the address, and the answers missed.
    known: BTreeMap<String, (Addr, u32)>,
    remove_after: NonZeroU32,
}

/// What an answer changes about the ring.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Change {
    /// Names and addresses.
    pub(crate) joined: Vec<(String, Addr)>,
    /// Names. One that is at another address now is in `joined` as well.
    pub(crate) left: BTreeSet<String>,
}

impl Members {
    pub(crate) fn new(servers: &Servers, remove_after: NonZeroU32) -> Self {
        Self {
            known: servers
                .iter()
                .map(|(name, addr)| (name.clone(), (addr.clone(), 0)))
                .collect(),
            remove_after,
        }
    }

    /// Take in an answer. Only a `scheduled` one counts against the servers
    /// missing from it: failures bring lookups close together, and several
    /// in a row would then say no more than one.
    pub(crate) fn answer(&mut self, servers: &Servers, scheduled: bool) -> Change {
        let mut change = Change::default();
        for (name, addr) in servers {
            let was = self.known.insert(name.clone(), (addr.clone(), 0));
            if was.as_ref().is_some_and(|(at, _)| at == addr) {
                continue;
            }
            change.joined.push((name.clone(), addr.clone()));
            if was.is_some() {
                change.left.insert(name.clone());
            }
        }
        if scheduled {
            self.known.retain(|name, (_, missing)| {
                if servers.contains_key(name) {
                    return true;
                }
                *missing += 1;
                let stays = *missing < self.remove_after.get();
                if !stays {
                    change.left.insert(name.clone());
                }
                stays
            });
        }
        change
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Servers named by their addresses.
    fn set(addrs: &[&str]) -> Servers {
        addrs.iter().map(|a| (a.to_string(), at(a))).collect()
    }

    fn at(addr: &str) -> Addr {
        Addr::parse(addr).unwrap()
    }

    fn change(joined: &[&str], left: &[&str]) -> Change {
        Change {
            joined: joined.iter().map(|a| (a.to_string(), at(a))).collect(),
            left: left.iter().map(ToString::to_string).collect(),
        }
    }

    #[test]
    fn a_server_joins_at_once_and_leaves_slowly() {
        let mut m = Members::new(&set(&["a:1", "b:1"]), REMOVE_AFTER);
        let now = set(&["a:1", "c:1"]);
        assert_eq!(m.answer(&now, true), change(&["c:1"], &[]));
        assert_eq!(m.answer(&now, true), change(&[], &[]));
        assert_eq!(m.answer(&now, true), change(&[], &["b:1"]));
        assert_eq!(m.answer(&now, true), change(&[], &[]));
        assert_eq!(m.answer(&set(&["a:1", "b:1", "c:1"]), true), {
            change(&["b:1"], &[])
        });
    }

    #[test]
    fn a_server_that_is_back_in_an_answer_starts_over() {
        let mut m = Members::new(&set(&["a:1", "b:1"]), REMOVE_AFTER);
        let (without, with) = (set(&["a:1"]), set(&["a:1", "b:1"]));
        for _ in 0..3 {
            assert_eq!(m.answer(&without, true), change(&[], &[]));
            assert_eq!(m.answer(&without, true), change(&[], &[]));
            assert_eq!(m.answer(&with, false), change(&[], &[]));
        }
    }

    #[test]
    fn an_unscheduled_answer_adds_but_does_not_count_against() {
        let mut m = Members::new(&set(&["a:1", "b:1"]), NonZeroU32::MIN);
        let now = set(&["a:1", "c:1"]);
        assert_eq!(m.answer(&now, false), change(&["c:1"], &[]));
        assert_eq!(m.answer(&now, false), change(&[], &[]));
        assert_eq!(m.answer(&now, true), change(&[], &["b:1"]));
    }

    #[test]
    fn a_named_server_that_moved_is_replaced() {
        let a_at = |addr: &str| Servers::from([("a".into(), at(addr))]);
        let mut m = Members::new(&a_at("x:1"), REMOVE_AFTER);
        assert_eq!(m.answer(&a_at("x:1"), true), Change::default());
        let moved = Change {
            joined: vec![("a".into(), at("y:1"))],
            left: BTreeSet::from(["a".into()]),
        };
        assert_eq!(m.answer(&a_at("y:1"), false), moved);
        assert_eq!(m.answer(&a_at("y:1"), true), Change::default());
    }

    #[test]
    fn servers_are_named_by_host_and_port() {
        let found = |servers: &[(&str, u16)], name: fn(&str, u16) -> String| {
            let server = |&(host, port): &(&str, u16)| {
                let addr = Addr::Name(format!("{host}:{port}").into());
                (host.to_string(), port, addr)
            };
            named(
                servers.iter().map(server).collect(),
                &NameBy(Arc::new(name)),
            )
        };
        let by_both = |host: &str, port| format!("{host}/{port}");
        let want = [("a/1", "a:1"), ("a/2", "a:2")].map(|(n, a)| (n.into(), at(a)));
        assert_eq!(
            found(&[("a", 1), ("a", 2), ("a", 1)], by_both).unwrap(),
            Servers::from(want)
        );
        found(&[("a", 1)], |_, _| String::new()).unwrap_err();
        let err = found(&[("a", 1), ("a", 2)], |host, _| host.into()).unwrap_err();
        assert!(err.to_string().contains("both named"), "{err}");
    }

    #[cfg(feature = "dns")]
    #[test]
    fn a_host_name_is_written_one_way() {
        for target in ["Cache-0.Example.", "cache-0.example", "CACHE-0.EXAMPLE"] {
            assert_eq!(host_name(target), "cache-0.example");
        }
    }

    #[tokio::test]
    async fn a_host_is_its_addresses_of_one_family() {
        let answer = Dns::host("localhost", 4433).lookup().await.unwrap();
        assert_eq!(
            answer.servers,
            Servers::from([("127.0.0.1".into(), at("127.0.0.1:4433"))])
        );
        assert_eq!(answer.refresh, REFRESH);
        let mut dns = Dns::host("::1", 4433).refresh(Duration::from_secs(1));
        let answer = dns.lookup().await.unwrap();
        assert_eq!(
            answer.servers,
            Servers::from([("::1".into(), at("[::1]:4433"))])
        );
        assert_eq!(answer.refresh, Duration::from_secs(1));
    }

    #[tokio::test]
    async fn a_host_that_had_ipv4_addresses_is_not_taken_without() {
        let mut v4 = false;
        host("::1", 1, &mut v4).await.unwrap();
        host("127.0.0.1", 1, &mut v4).await.unwrap();
        host("::1", 1, &mut v4).await.unwrap_err();
        host("127.0.0.1", 1, &mut v4).await.unwrap();
    }

    #[test]
    #[should_panic(expected = "non-stop")]
    fn a_zero_refresh_is_refused() {
        let _ = Dns::host("localhost", 4433).refresh(Duration::ZERO);
    }
}
