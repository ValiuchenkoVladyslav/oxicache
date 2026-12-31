//! The server at one address: its connection ([`Client`]), and what the
//! [`Failover`] policy makes of how that goes.

use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;

use oxicache_wire::Status;
use tokio::sync::Notify;
use tokio::time::Instant;

use crate::{Addr, Client, Error, Tcp};

/// What a cluster does with a server it cannot reach, and with a zone that has
/// lost too many of them.
///
/// A server is dropped after `failures` connection failures in a row (reset,
/// closed, timed out), or at once if it refuses the connection, as nothing
/// listens there then. No request goes to it from then on: its keys are taken
/// over by the other servers of its zone, as memcached clients that eject hosts
/// have them do. It is sent a ping every `retry`, and one answer of any kind (a
/// value, a miss, even a refusal) puts it back and clears the count.
///
/// A zone is up while `min_up` of its servers are. When the one the client uses
/// goes down, the client tries the others at once; see [`Cluster`](crate::Cluster).
///
/// A failure is a connection that was lost or a connect attempt that
/// failed, not a call: the calls one lost connection fails together are
/// one failure between them. An attempt fails if it takes longer than
/// [`Tcp::connect_timeout`], 5 s by default,
/// and it is a failure even if the calls that waited for it gave up sooner.
///
/// A connection that calls wait on and that brings nothing for
/// [`Tcp::silence`], 5 s by default, is lost too: a machine that lost its
/// power or its network does not hang up. A single call has no timeout.
/// Bound one with `tokio::time::timeout`, which leaves the connection in step
/// (a dropped call's answer is read and discarded) and is not a failure: the
/// server stays in the ring. A write cut short so may still be applied.
#[derive(Clone, Copy, Debug)]
pub struct Failover {
    /// Connection failures in a row before the server is dropped; a refused
    /// connection is enough by itself. Counts above 65 535 are taken as 65 535,
    /// the most the cluster keeps.
    pub failures: NonZeroU32,
    /// How long after a dropped server was last tried it is sent a ping. While
    /// no zone is up all of them are tried this often.
    pub retry: Duration,
    /// How many servers of a zone have to be up for the zone to be; all of them
    /// if it has fewer. The last servers of a failing zone get all its load, so
    /// a zone whose servers cannot carry that needs more than one. With as many
    /// as a zone has, it is down whenever one of its servers restarts.
    pub min_up: NonZeroUsize,
    /// How long half of the home zone's servers have to have been up before a
    /// client that went to another zone returns, for the first one back not to
    /// be flooded. They are pinged every `retry`, and it is one of those answers
    /// that brings the client home.
    pub home_after: Duration,
}

impl Default for Failover {
    /// Two failures in a row, a ping every 15 s, a zone that is up while any
    /// of its servers is, and home again once half of it was up for 30 s.
    fn default() -> Self {
        Self {
            failures: NonZeroU32::new(2).expect("2 is not zero"),
            retry: Duration::from_secs(15),
            min_up: NonZeroUsize::MIN,
            home_after: Duration::from_secs(30),
        }
    }
}

/// The server at one address: its client, and what the failure policy knows
/// about it. Who it is, it says itself ([`Client::who`]).
pub(crate) struct Node {
    pub(crate) addr: Addr,
    /// The zone it is listed in, by its place there.
    pub(crate) zone: usize,
    pub(crate) client: Client,
    /// The client's [`setbacks`](Client::setbacks) count as of the last
    /// failure counted, so that the other calls that failed with it are
    /// not counted again.
    counted: AtomicU64,
    /// Failures since the last answer and, when the server is dropped, the
    /// millisecond after the cluster's epoch it is to be sent a ping. One
    /// word, so an answering call and a failing call cannot interleave into
    /// "dropped, with a clear count", which no later answer would clear.
    health: AtomicU64,
    /// The millisecond it was last put back at, or if it never was dropped, that
    /// it was first heard of.
    since: AtomicU64,
    /// What those milliseconds are counted from.
    epoch: Instant,
}

/// Bits of [`Node::health`] holding when the next ping is due; the rest count the
/// failures. 2^48 ms is 8900 years of uptime, and a count is only ever
/// compared with a limit, so both saturate rather than wrap.
const DEADLINE_BITS: u32 = 48;
const DEADLINE_MAX: u64 = (1 << DEADLINE_BITS) - 1;
const FAILURES_MAX: u32 = (u64::MAX >> DEADLINE_BITS) as u32;

/// The longest a clock is asked to wait: none could not add it.
pub(crate) const LONGEST: Duration = Duration::from_secs(365 * 24 * 3600);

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

/// When a server that is dropped `now` is to be sent a ping.
fn due(policy: Failover, now: u64) -> u64 {
    let retry = u64::try_from(policy.retry.as_millis()).unwrap_or(u64::MAX);
    now.saturating_add(retry).max(1)
}

impl Node {
    /// The server at `addr`, not connected yet.
    pub(crate) fn new(
        addr: &Addr,
        zone: usize,
        tcp: Tcp,
        news: &Arc<Notify>,
        epoch: Instant,
    ) -> Arc<Self> {
        Arc::new(Self {
            addr: addr.clone(),
            zone,
            client: Client::new(addr.clone(), tcp, news.clone()),
            counted: AtomicU64::new(0),
            health: AtomicU64::new(HEALTHY),
            since: AtomicU64::new(epoch.elapsed().as_millis() as u64),
            epoch,
        })
    }

    fn now(&self) -> u64 {
        self.epoch.elapsed().as_millis() as u64
    }

    /// Whether the server is used: it was not dropped, or has answered since.
    #[inline]
    pub(crate) fn is_up(&self) -> bool {
        deadline(self.health.load(Relaxed)) == 0
    }

    /// Whether it is up and is known to have been for `time`.
    pub(crate) fn is_up_for(&self, time: Duration) -> bool {
        let since = Duration::from_millis(self.since.load(Relaxed));
        self.is_up() && self.epoch.elapsed().saturating_sub(since) >= time
    }

    /// The server answered, whatever it answered: it is up, and whatever
    /// it failed with before does not count any more. Whether it was down.
    pub(crate) fn answered(&self) -> bool {
        // Store only when there is something to clear, so the common path
        // does not write a line every other caller reads.
        let mut was_down = false;
        if self.health.load(Relaxed) != HEALTHY {
            was_down = deadline(self.health.swap(HEALTHY, Relaxed)) != 0;
            if was_down {
                self.since.store(self.now(), Relaxed);
            }
        }
        let failed = self.client.failed();
        if self.counted.load(Relaxed) < failed {
            self.counted.fetch_max(failed, Relaxed);
        }
        was_down
    }

    /// When the server is to be sent a ping; `None` if it is up.
    pub(crate) fn due(&self) -> Option<Instant> {
        let due = Some(deadline(self.health.load(Relaxed))).filter(|&d| d != 0)?;
        Some(self.epoch + Duration::from_millis(due).min(LONGEST))
    }

    /// It is being sent a ping, and the next one is due after `policy`'s time
    /// unless it answers.
    pub(crate) fn pinged(&self, policy: Failover) {
        let next = due(policy, self.now());
        let _ = self.health.try_update(Relaxed, Relaxed, |seen| {
            (deadline(seen) != 0).then(|| health(failures(seen), next))
        });
    }

    /// Count a connect attempt that failed after every call waiting for it
    /// had given up, so that none of them reported it: as of when it did, so
    /// that a server that may be back is sent a ping at once. Whether that is
    /// one to look for elsewhere, as for [`failed`](Self::failed).
    pub(crate) fn unreported(&self, failover: Option<Failover>) -> bool {
        let failed = self.client.failed();
        if self.counted.load(Relaxed) >= failed || self.counted.fetch_max(failed, Relaxed) >= failed
        {
            return false;
        }
        let (at, refused) = self.client.failed_at();
        let at = at.duration_since(self.epoch).as_millis() as u64;
        self.fail(failover, refused, at)
    }

    /// Take in that a call failed with `e`, as the server is
    /// [`unreachable`]. Whether that is one to look for elsewhere: it was
    /// dropped, or there is no policy that ever would.
    pub(crate) fn failed(&self, failover: Option<Failover>, e: &Error) -> bool {
        self.new_setback() && self.fail(failover, is_refused(e), self.now())
    }

    /// Whether a call that failed for want of a connection failed with a
    /// connection loss or connect attempt not counted yet, and if so count
    /// it: one lost connection fails every call queued on it, and it is
    /// one failure.
    fn new_setback(&self) -> bool {
        let seen = self.client.setbacks();
        self.counted.fetch_max(seen, Relaxed) < seen
    }

    /// One connection failure; drops the server once they add up, or if the
    /// connection was `refused`.
    fn fail(&self, failover: Option<Failover>, refused: bool, now: u64) -> bool {
        let mut seen = self.health.load(Relaxed);
        loop {
            let failures = failures(seen) + 1;
            let (deadline, gone) = match failover {
                Some(policy) if refused || failures >= limit(policy) => (due(policy, now), true),
                // Below the limit the server stays as it is, up or down.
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

    /// The server did not answer in time when it was asked whether it is there:
    /// it is not used until it does, rather than costing the first keys that
    /// hash to it a failure.
    pub(crate) fn drop_out(&self, failover: Option<Failover>) {
        // What failed so far is behind the drop; a later call that shares
        // that attempt's outcome is not news.
        self.counted.fetch_max(self.client.setbacks(), Relaxed);
        if let Some(policy) = failover {
            let now = self.now();
            // It has the time of the next one already if this was the ping that was
            // due.
            let next = deadline(self.health.load(Relaxed));
            let next = if next > now { next } else { due(policy, now) };
            self.health.store(health(limit(policy), next), Relaxed);
        }
    }
}

/// Whether nothing listens where the server is said to be.
fn is_refused(e: &Error) -> bool {
    matches!(e, Error::Io(e) if crate::is_refused(e.kind()))
}

/// Whether an error says the server is not answering, as opposed to
/// answering something the call did not want. A refused token counts: until it is
/// right there is no use for the server. So does one that does not say who it is,
/// or does not speak the protocol.
pub(crate) fn unreachable(e: &Error) -> bool {
    matches!(
        e,
        Error::Io(_)
            | Error::Closed
            | Error::InvalidStatus(_)
            | Error::ResponseTooLarge(_)
            | Error::Identity(_)
            | Error::Status {
                status: Status::Unauthorized,
                ..
            }
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node() -> Arc<Node> {
        let addr = Addr::parse("127.0.0.1:1").unwrap();
        Node::new(&addr, 0, Tcp::new(""), &Arc::default(), Instant::now())
    }

    /// However long it is waited for: a server whose address leads nowhere any more
    /// is found at its new one as soon as another.
    #[tokio::test(start_paused = true)]
    async fn the_next_ping_is_due_from_when_the_last_was_sent() {
        let policy = Failover::default();
        let (n, start) = (node(), Instant::now());
        let second = Duration::from_secs(1);
        n.drop_out(Some(policy));
        assert_eq!(n.due(), Some(start + 15 * second));
        for round in 1..4 {
            tokio::time::sleep_until(start + round * 15 * second).await;
            n.pinged(policy);
            tokio::time::advance(2 * second).await;
            n.drop_out(Some(policy));
            assert_eq!(n.due(), Some(start + (round + 1) * 15 * second));
        }
    }

    /// A server that is down stays so until it answers; until then it is due a
    /// ping every so often.
    #[tokio::test(start_paused = true)]
    async fn a_dropped_server_is_back_when_it_answers() {
        let policy = Failover::default();
        let (n, start) = (node(), Instant::now());
        let second = Duration::from_secs(1);
        assert_eq!((n.is_up(), n.due()), (true, None));
        n.fail(Some(policy), false, 1);
        assert!(n.is_up(), "it takes two");
        assert!(!n.answered(), "it was not down");
        assert!(n.is_up_for(Duration::ZERO));
        assert!(!n.is_up_for(second), "it was not heard of before");
        n.fail(Some(policy), true, 1);
        assert!(!n.is_up(), "but one if it is refused");
        assert_eq!(
            n.due(),
            Some(start + 15 * second + Duration::from_millis(1))
        );
        tokio::time::advance(10 * second).await;
        n.pinged(policy);
        assert_eq!((n.is_up(), n.due()), (false, Some(start + 25 * second)));
        assert!(!n.is_up_for(Duration::ZERO));
        assert!(n.answered());
        n.pinged(policy);
        assert_eq!((n.is_up(), n.due()), (true, None), "it overtook the ping");
        assert!(n.is_up_for(Duration::ZERO) && !n.is_up_for(second));
        tokio::time::advance(second).await;
        assert!(n.is_up_for(second));
    }

    /// A limit past what the count holds is the most it holds, not a
    /// count that never gets there.
    #[tokio::test]
    async fn a_limit_past_the_count_s_range_still_drops() {
        let policy = Failover {
            failures: NonZeroU32::new(70_000).unwrap(),
            ..Failover::default()
        };
        let n = node();
        n.health.store(health(FAILURES_MAX - 2, 0), Relaxed);
        n.fail(Some(policy), false, 1);
        assert!(n.is_up(), "one short of the limit");
        n.fail(Some(policy), false, 1);
        assert!(!n.is_up(), "at the count's limit");
        n.drop_out(Some(policy));
        assert_eq!(failures(n.health.load(Relaxed)), FAILURES_MAX);
    }
}
