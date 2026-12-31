//! The invalidation log: how servers that never talk to each other learn that
//! a key they hold a copy of has changed elsewhere.
//!
//! There are three logs in the broker (`nats` or `kafka`). The *general* one
//! has every key that was updated, and all servers read it. The *zone* log has
//! those that were filled while a server of the zone was away, and the *state*
//! log says which are; both are read within the zone. A server deletes the keys
//! it reads, unless it wrote the entry itself.
//!
//! No operation waits for any of this: a worker puts a key in the `outbox` and
//! goes on. One thread, `oxicache-log`, sends and reads, on a runtime of its
//! own. It does so in *sessions* (`driver`), each over one connection to the
//! broker and ended by the first thing that goes wrong. Before a session uses
//! anything it reads, and every second after, it compares what it has read with
//! what there is (`Reading::check`), so that nothing is missed however the
//! connection or the broker failed.

mod driver;
mod entry;
mod kafka;
pub mod memory;
mod nats;
mod outbox;
mod settings;
pub mod tls;

use std::fmt;
use std::mem::DropGuard;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use oxicache_core::{Cache, MAX_KEY};
use parking_lot::{Condvar, Mutex};
use tokio::runtime::Runtime;
use tokio::sync::watch;
use tracing::{error, info, warn};

pub use entry::Marks;
pub use settings::{Args, Broker, Cluster, Login, Sasl, Settings};

use crate::tcp::instance;
use driver::{Left, SKEW};
use entry::{Mark, Stamp, State};
use outbox::{Outbox, To};
use settings::Names;

/// How long entries are kept. A server that was away for longer starts empty.
pub const RETENTION: Duration = Duration::from_secs(60 * 60);
/// The memory for keys not sent yet, unless set otherwise.
pub const DEFAULT_QUEUE: usize = 64 << 20;

/// How long a starting server tries to reach the log before it starts without.
const REACH: Duration = Duration::from_secs(10);
/// How long the broker gets to take an "away".
const ANNOUNCE: Duration = Duration::from_secs(5);
/// From the "away" of a server until its zone counts on it being so.
const NOTICE: Duration = Duration::from_secs(1);
/// How long a server that comes back gets to read what it missed.
const REPLAY: Duration = Duration::from_secs(60);
/// How long a server that leaves gets to send what it still has. A broker may have
/// died just then, and others take its place within 15 s.
const FLUSH: Duration = Duration::from_secs(20);

#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Nothing that trying again would help with.
    #[error("{0}")]
    Setup(String),
    #[error("{0}")]
    Broker(String),
    #[error("no answer from the broker")]
    Timeout,
    #[error("the connection was lost")]
    Lost,
}

type Result<T, E = Error> = std::result::Result<T, E>;

/// The logs there are.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Of {
    Keys(To),
    State,
}

impl Of {
    const ALL: [Self; 3] = [Self::Keys(To::General), Self::Keys(To::Zone), Self::State];
}

impl fmt::Display for Of {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Keys(To::General) => "general",
            Self::Keys(To::Zone) => "zone",
            Self::State => "state",
        })
    }
}

/// How a log stands to one who has read it up to a [`Mark`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Standing {
    /// Whatever there is after the mark is there to be read: up to this number,
    /// which the next entry will have.
    Good(u64),
    /// What was read is not what is there: the broker went back to older data.
    Older,
    /// Entries after the mark are gone.
    Expired,
}

/// Where the logs are kept.
trait Provider {
    type Session: Session;
    /// Whether the broker itself says so when an "away" expires.
    const EXPIRES: bool;

    /// Connect. Creates the logs that are not there, and refuses, with
    /// [`Error::Setup`], those that are not set up as they have to be.
    fn connect(&self) -> impl Future<Output = Result<Self::Session>>;
}

/// A connection to the broker.
trait Session {
    type Reading: Reading;

    fn read(&self, of: Of) -> impl Future<Output = Result<Self::Reading>>;

    /// Write these keys, as [`entry::keys`] reads them, and return once most of
    /// the brokers have them.
    fn send(&self, to: To, keys: &[u8]) -> impl Future<Output = Result<()>>;

    /// Write this to the state log, likewise.
    fn announce(&self, state: State) -> impl Future<Output = Result<()>>;

    /// The body of the newest entry of a log.
    fn last(&self, of: Of) -> impl Future<Output = Result<Option<Vec<u8>>>>;

    /// Returns when the connection is gone.
    fn lost(&self) -> impl Future<Output = Error>;
}

/// Who reads a log.
trait Reading {
    /// Compare `mark`, of which the number is known, with what the log has now.
    fn check(&mut self, mark: Mark) -> impl Future<Output = Result<Standing>>;

    /// The mark of one who has read all that was written before `time`.
    fn find(&mut self, time: u64) -> impl Future<Output = Result<Mark>>;

    /// Give `sink` the time and the body of entries that follow `mark`, in order,
    /// and move `mark` past them. Returns when there were some, or at `until`;
    /// `true` asks for a [`check`](Self::check) right away. Entries `sink` was
    /// given are to be used, and `mark` is right, also if this fails after them.
    fn read(
        &mut self,
        mark: &mut Mark,
        until: tokio::time::Instant,
        sink: &mut impl FnMut(u64, &[u8]),
    ) -> impl Future<Output = Result<bool>>;
}

/// A server's side of the log, shared by its workers and the log's thread.
pub struct Log {
    outbox: Outbox,
    /// Whether fills are logged: a server of the zone is away, or it is not
    /// known that none is.
    fills: AtomicBool,
    stats: Stats,
}

#[derive(Default)]
struct Stats {
    up: AtomicBool,
    sent: AtomicU64,
    read: AtomicU64,
    removed: AtomicU64,
    cleared: AtomicU64,
    foreign: AtomicU64,
    /// By [`To`]: when this server is known to have read all there was, in
    /// nanoseconds since 1970 by its own clock; 0 before it was.
    current: [AtomicU64; 2],
}

impl Log {
    fn new(queue: usize) -> Self {
        Self {
            outbox: Outbox::new(queue),
            fills: AtomicBool::new(true),
            stats: Stats::default(),
        }
    }

    /// `key` was changed: every other copy is wrong.
    #[inline]
    pub fn changed(&self, key: &[u8]) {
        // No cache has a longer one.
        if key.len() <= MAX_KEY {
            self.outbox.put(To::General, key);
        }
    }

    /// What was missing was stored under `key`: other copies are as good, but one
    /// of a server that is away may not be when it returns.
    #[inline]
    pub fn filled(&self, key: &[u8]) {
        if self.logs_fills() && key.len() <= MAX_KEY {
            self.outbox.put(To::Zone, key);
        }
    }

    /// How many keys are not written yet.
    pub fn queued(&self) -> usize {
        self.outbox.len()
    }

    /// Whether [`filled`](Self::filled) does anything.
    pub fn logs_fills(&self) -> bool {
        self.fills.load(Relaxed)
    }

    /// What was put in since the last time, of the general and of the zone log.
    #[cfg(test)]
    pub(crate) fn logged(&self) -> [Vec<String>; 2] {
        To::ALL.map(|to| {
            let mut taken = self.outbox.take(to);
            let mut keys = Vec::new();
            while !taken.is_empty() {
                let next = entry::keys(taken.next(usize::MAX));
                keys.extend(next.map(|k| String::from_utf8_lossy(k).into_owned()));
                taken.written();
            }
            keys.sort_unstable();
            keys
        })
    }

    #[cfg(test)]
    pub(crate) fn for_tests(fills: bool) -> Self {
        let log = Self::new(1 << 20);
        log.fills.store(fills, Relaxed);
        log
    }

    /// Every number, for `/metrics`: name, help, and the values by log.
    pub(crate) fn metrics(&self, mut metric: impl FnMut(&str, &str, &[(&str, u64)])) {
        let s = &self.stats;
        let mut one = |name: &str, help: &str, value: u64| metric(name, help, &[("", value)]);
        one(
            "oxicache_log_up",
            "Whether the invalidation log is connected and read",
            u64::from(s.up.load(Relaxed)),
        );
        one(
            "oxicache_log_logs_fills",
            "Whether fills are logged, since a server of the zone is away or may be",
            u64::from(self.logs_fills()),
        );
        one(
            "oxicache_log_queued",
            "Keys not written to the log yet",
            self.queued() as u64,
        );
        one(
            "oxicache_log_dropped_total",
            "Keys that found the queue full and will never be written",
            self.outbox.dropped(),
        );
        one(
            "oxicache_log_sent_total",
            "Keys written to the log",
            s.sent.load(Relaxed),
        );
        one(
            "oxicache_log_read_total",
            "Keys of other servers read from the log",
            s.read.load(Relaxed),
        );
        one(
            "oxicache_log_removed_total",
            "Cached entries removed because of what was read",
            s.removed.load(Relaxed),
        );
        one(
            "oxicache_log_cleared_total",
            "Times the cache was emptied because log entries expired unread",
            s.cleared.load(Relaxed),
        );
        one(
            "oxicache_log_foreign_total",
            "Messages ignored since another version wrote them",
            s.foreign.load(Relaxed),
        );
        let now = entry::now();
        let behind = |to: To| match s.current[to as usize].load(Relaxed) {
            0 => 0,
            at => now.saturating_sub(at) / 1_000_000_000,
        };
        metric(
            "oxicache_log_behind_seconds",
            "How long ago this server is known to have read all of the log",
            &[
                ("log=\"general\"", behind(To::General)),
                ("log=\"zone\"", behind(To::Zone)),
            ],
        );
    }
}

/// What the log's thread and those who wait for it share.
struct Shared {
    log: Arc<Log>,
    cache: Arc<Cache>,
    stamp: Stamp,
    retention: Duration,
    progress: Mutex<Progress>,
    /// Notified when `progress` changes.
    moved: Condvar,
}

struct Progress {
    marks: Marks,
    /// By [`To`]: whether all is read that was there when this began.
    caught_up: [bool; 2],
    /// What the zone was last told of this server.
    said: Option<State>,
}

impl Shared {
    fn change(&self, f: impl FnOnce(&mut Progress)) {
        f(&mut self.progress.lock());
        self.moved.notify_all();
    }

    /// Wait until `f` is true of the progress, for `most` at the longest.
    fn wait(&self, most: Duration, f: impl Fn(&Progress) -> bool) -> bool {
        let mut p = self.progress.lock();
        self.moved.wait_while_for(&mut p, |p| !f(p), most);
        f(&p)
    }
}

/// What the log's thread is told from outside. It ends when nobody is left who
/// could tell it something.
#[derive(Clone, Copy, Default)]
struct Orders {
    /// What the zone is to be told of this server.
    say: Option<State>,
    /// Send all there is as fast as it goes, late or not.
    flush: bool,
}

/// A starting server's part in the log, before anything is read into its cache.
pub struct Starting {
    settings: Settings,
    names: Names,
    stamp: Stamp,
    source: u64,
}

impl Starting {
    /// Of the server `name` of `zone`.
    pub fn new(settings: Settings, name: &str, zone: &str) -> Result<Self> {
        let kind = settings.broker.kind();
        let source = format!("{kind} {} {zone} {name}", settings.prefix);
        Ok(Self {
            names: Names::new(&settings.prefix, zone)?,
            stamp: Stamp::new(name, zone),
            source: entry::number(&source),
            settings,
        })
    }

    /// Look at the log before this server takes part in it. Fails if it must not:
    /// the log is not set up as it has to be, or another version writes to it. A
    /// log that cannot be reached is no failure.
    ///
    /// `note` is what a snapshot was kept with. Returns where to read on from if
    /// that snapshot is still good: the last that the zone heard of this server is that
    /// it left just this one, and all that was logged since is there to be read.
    pub fn check(&self, note: Option<&[u8]>) -> Result<Option<Marks>> {
        let marks = note.and_then(|n| {
            let marks = Marks::decode(n, self.source);
            if marks.is_none() {
                warn!("starting empty: the snapshot was not kept with this log");
            }
            marks
        });
        match self.reach(marks.map_or(Left::Nothing, Left::Snapshot)) {
            Err(e) if !matches!(e, Error::Setup(_)) => {
                error!("starting empty, and without the invalidation log for now: {e}");
                Ok(None)
            }
            looked => looked,
        }
    }

    /// [`check`](Self::check) for a server that cannot get to where its snapshot is,
    /// and starts without. One from before may be there, for a later start to find. It
    /// is no good once the zone is told that this server is back. Fails if that could
    /// not be told: this server must not serve then.
    pub fn check_unseen(&self) -> Result<()> {
        self.reach(Left::Unseen).map(|_| ())
    }

    /// Look at the log, for [`REACH`] if it cannot be reached.
    fn reach(&self, snapshot: Left) -> Result<Option<Marks>> {
        let rt = runtime()?;
        let end = Instant::now() + REACH;
        loop {
            let left = end.saturating_duration_since(Instant::now());
            let look = async { tokio::time::timeout(left, self.look(snapshot)).await };
            let failed = match rt.block_on(look) {
                Ok(Ok(marks)) => return Ok(marks),
                Ok(Err(e @ Error::Setup(_))) => return Err(e),
                Ok(Err(e)) => e,
                Err(_) => Error::Timeout,
            };
            if Instant::now() + driver::PAUSE >= end {
                return Err(failed);
            }
            std::thread::sleep(driver::PAUSE);
        }
    }

    async fn look(&self, snapshot: Left) -> Result<Option<Marks>> {
        let Self {
            settings,
            names,
            stamp,
            ..
        } = self;
        let (stamp, kept) = (*stamp, settings.retention);
        match &settings.broker {
            Broker::Nats(at) => {
                let nats = nats::Nats::new(at, names, settings, stamp);
                driver::look(&nats, stamp, kept, snapshot).await
            }
            Broker::Kafka(at) => {
                let kafka = kafka::Kafka::new(at, names, settings, stamp);
                driver::look(&kafka, stamp, kept, snapshot).await
            }
            Broker::Memory(at) => {
                let memory = memory::Memory::new(at, names, stamp);
                driver::look(&memory, stamp, kept, snapshot).await
            }
        }
    }

    async fn run(&self, shared: &Shared, orders: watch::Receiver<Orders>) {
        let Self {
            settings,
            names,
            stamp,
            ..
        } = self;
        match &settings.broker {
            Broker::Nats(at) => {
                let nats = nats::Nats::new(at, names, settings, *stamp);
                driver::run(&nats, shared, orders).await;
            }
            Broker::Kafka(at) => {
                let kafka = kafka::Kafka::new(at, names, settings, *stamp);
                driver::run(&kafka, shared, orders).await;
            }
            Broker::Memory(at) => {
                let memory = memory::Memory::new(at, names, *stamp);
                driver::run(&memory, shared, orders).await;
            }
        }
    }

    /// Take part in the log: read it into `cache`, and send what is put in
    /// [`Following::log`]. With `from`, the cache was loaded from a snapshot kept
    /// with these marks, and has all that was logged since when this returns, or
    /// is empty. Without, the log is read from now on.
    pub fn follow(self, cache: &Arc<Cache>, from: Option<Marks>) -> Result<Following> {
        let this = Arc::new(self);
        if let Some(from) = from {
            let start = Instant::now();
            // That a snapshot is still good was found out just now.
            let whole = To::ALL.map(|to| from[to].next.map_or(from[to].time, |_| entry::now()));
            let following = Following::start(&this, cache, from, whole)?;
            if following.shared.wait(REPLAY, |p| p.caught_up == [true; 2]) {
                info!(
                    removed = following.shared.log.stats.removed.load(Relaxed),
                    took = ?start.elapsed(),
                    "read what was logged since the snapshot"
                );
                return Ok(following);
            }
            following.end();
            cache.del_all();
            error!("starting empty: what was logged since the snapshot could not be read");
        }
        // The broker's clock need not agree with this one. To read some that were
        // written before now costs nothing.
        let now = entry::now();
        let since = Mark::since(now.saturating_sub(entry::nanos(SKEW)));
        let from = Marks {
            // No snapshot has it, and none is kept before `away` gives it another.
            snapshot: 0,
            general: since,
            zone: since,
        };
        Following::start(&this, cache, from, [now; 2])
    }
}

/// A server's part in the log while it serves.
pub struct Following {
    shared: Arc<Shared>,
    source: u64,
    orders: watch::Sender<Orders>,
    thread: JoinHandle<()>,
}

impl Following {
    /// `whole` is when the cache is known to have lacked nothing, by [`To`].
    fn start(
        this: &Arc<Starting>,
        cache: &Arc<Cache>,
        from: Marks,
        whole: [u64; 2],
    ) -> Result<Self> {
        let log = Log::new(this.settings.queue);
        for (current, whole) in log.stats.current.iter().zip(whole) {
            current.store(whole, Relaxed);
        }
        let shared = Arc::new(Shared {
            log: Arc::new(log),
            cache: cache.clone(),
            stamp: this.stamp,
            retention: this.settings.retention,
            progress: Mutex::new(Progress {
                marks: from,
                caught_up: [false; 2],
                said: None,
            }),
            moved: Condvar::new(),
        });
        let (orders, told) = watch::channel(Orders::default());
        let rt = runtime()?;
        let (this2, shared2) = (this.clone(), shared.clone());
        let thread = std::thread::Builder::new()
            .name("oxicache-log".into())
            .spawn(move || rt.block_on(this2.run(&shared2, told)))
            .map_err(|e| Error::Setup(format!("starting a thread: {e}")))?;
        Ok(Self {
            shared,
            source: this.source,
            orders,
            thread,
        })
    }

    /// For [`Options::log`](crate::Options::log).
    pub fn log(&self) -> Arc<Log> {
        self.shared.log.clone()
    }

    /// Tell the zone that this server serves its keys again, as soon as the log
    /// takes it.
    pub fn back(&self) {
        self.orders.send_modify(|o| o.say = Some(State::Back));
    }

    /// Tell the zone that this server is about to leave, and wait until the others
    /// count on it. `false` if that could not be told: they will not log what they
    /// store in its place, so it must not come back with the entries it has now.
    ///
    /// Only for one that is to come back with them: nobody has to log anything for
    /// another. No earlier snapshot is good from then on, as this one has a number of
    /// its own.
    pub fn away(&self) -> bool {
        let snapshot = instance();
        let away = Some(State::Away(snapshot));
        self.shared.change(|p| p.marks.snapshot = snapshot);
        self.orders.send_modify(|o| o.say = away);
        let said = self.shared.wait(ANNOUNCE, |p| p.said == away);
        if said {
            std::thread::sleep(NOTICE);
        } else {
            error!("the zone could not be told that this server leaves");
        }
        said
    }

    /// Send what is left and stop. Returns the note to keep a snapshot of the cache
    /// with, which this holds no longer.
    pub fn finish(self) -> Vec<u8> {
        self.orders.send_modify(|o| o.flush = true);
        let end = Instant::now() + FLUSH;
        let outbox = &self.shared.log.outbox;
        while outbox.len() > 0 && Instant::now() < end {
            std::thread::sleep(Duration::from_millis(1));
        }
        let lost = outbox.len();
        if lost > 0 {
            error!(
                keys = lost,
                "not all could be written to the invalidation log: other servers keep old values"
            );
        }
        let source = self.source;
        self.end().encode(source)
    }

    /// Stop, and say how far was read.
    fn end(self) -> Marks {
        drop(self.orders);
        if self.thread.join().is_err() {
            error!("the invalidation log's thread panicked");
        }
        self.shared.progress.lock().marks
    }
}

/// Dropped by itself, a runtime waits for the names that are still being looked up:
/// as long as it takes a DNS that does not answer.
fn runtime() -> Result<DropGuard<Runtime, fn(Runtime)>> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| Error::Setup(format!("starting a runtime: {e}")))?;
    Ok(DropGuard::new(rt, Runtime::shutdown_background))
}

#[cfg(test)]
mod tests;
