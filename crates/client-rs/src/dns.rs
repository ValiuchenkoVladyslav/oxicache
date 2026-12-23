//! DNS as the source of a cluster's servers: what is looked up ([`Dns`]),
//! and which addresses an answer adds to the cluster or takes out of it
//! ([`Members`]). [`Cluster::discover`](crate::Cluster::discover) puts the
//! two on a timer.
//!
//! The TypeScript client's `src/dns.ts` and `src/discovery.ts` follow the
//! same rules, so that clients of one cluster end up with the same servers.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::num::NonZeroU32;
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
/// It only says where they are. What they are called and which zone they are
/// in, they say themselves, so one name does for all the zones there are:
/// on Kubernetes, one headless Service over the pods of every zone.
/// `Dns::srv` (with the `dns` feature) reads SRV records, which name a host
/// and a port each; [`Dns::host`] reads address records, for servers that all
/// use one port.
///
/// An answer is trusted with care. A server that appears in one joins at
/// once, while one that disappears goes only after it was missing
/// from [`remove_after`](Self::remove_after) scheduled answers in a row,
/// and an answer that is empty, or a lookup that fails, changes nothing.
#[derive(Clone, Debug)]
pub struct Dns {
    source: Source,
    refresh: Option<Duration>,
    pub(crate) remove_after: NonZeroU32,
}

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
    /// Where the servers are; never empty, and each once.
    pub(crate) servers: Vec<Addr>,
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
    /// every client has to put the same servers on its rings, each for an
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
            refresh: None,
            remove_after: REMOVE_AFTER,
        }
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

    /// Look the name up once. No servers is an error.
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
            .and_then(|(mut servers, ttl)| {
                if servers.is_empty() {
                    return Err(io::Error::new(
                        io::ErrorKind::NotFound,
                        "no servers in the answer",
                    ));
                }
                servers.sort_unstable();
                servers.dedup();
                Ok(Answer {
                    servers,
                    refresh: self.refresh.or(ttl).unwrap_or(REFRESH),
                })
            })
            .map_err(|e| io::Error::new(e.kind(), format!("dns lookup of {name}: {e}")))
    }
}

/// The host an SRV record names, written one way, so that one server is not
/// taken for two: DNS ignores case and may repeat the case of whoever asked
/// first, and resolvers differ about the trailing dot. The TypeScript client's
/// `hostName` does the same.
#[cfg(feature = "dns")]
fn host_name(target: &str) -> String {
    target
        .strip_suffix('.')
        .unwrap_or(target)
        .to_ascii_lowercase()
}

/// The servers a lookup found, and how long the answer is good for if it
/// says.
type Found = (Vec<Addr>, Option<Duration>);

/// The addresses of `name`. `had_v4` is whether an earlier answer had IPv4
/// ones: glibc answers with the AAAA records alone when the A query failed,
/// and taking those would connect to every server a second time.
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
    Ok((addrs.into_iter().map(Addr::Ip).collect(), None))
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
                Addr::parse(&format!("{host}:{}", srv.port))
            }
            _ => None,
        })
        .collect();
    Ok((servers, Some(ttl)))
}

/// Where the servers of the cluster are, each with the scheduled answers in a
/// row it has been missing from.
pub(crate) struct Members {
    known: BTreeMap<Addr, u32>,
    remove_after: NonZeroU32,
}

/// What an answer changes.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Change {
    pub(crate) joined: Vec<Addr>,
    pub(crate) left: BTreeSet<Addr>,
}

impl Members {
    pub(crate) fn new(servers: &[Addr], remove_after: NonZeroU32) -> Self {
        Self {
            known: servers.iter().map(|addr| (addr.clone(), 0)).collect(),
            remove_after,
        }
    }

    /// Take in an answer. Only a `scheduled` one counts against the servers
    /// missing from it: failures bring lookups close together, and several
    /// in a row would then say no more than one.
    pub(crate) fn answer(&mut self, servers: &[Addr], scheduled: bool) -> Change {
        let mut change = Change::default();
        for addr in servers {
            if self.known.insert(addr.clone(), 0).is_none() {
                change.joined.push(addr.clone());
            }
        }
        if scheduled {
            self.known.retain(|addr, missing| {
                if servers.contains(addr) {
                    return true;
                }
                *missing += 1;
                let stays = *missing < self.remove_after.get();
                if !stays {
                    change.left.insert(addr.clone());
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

    fn set(addrs: &[&str]) -> Vec<Addr> {
        addrs.iter().map(|a| at(a)).collect()
    }

    fn at(addr: &str) -> Addr {
        Addr::parse(addr).unwrap()
    }

    fn change(joined: &[&str], left: &[&str]) -> Change {
        Change {
            joined: set(joined),
            left: left.iter().map(|a| at(a)).collect(),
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
        assert_eq!(answer.servers, set(&["127.0.0.1:4433"]));
        assert_eq!(answer.refresh, REFRESH);
        let mut dns = Dns::host("::1", 4433).refresh(Duration::from_secs(1));
        let answer = dns.lookup().await.unwrap();
        assert_eq!(answer.servers, set(&["[::1]:4433"]));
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
