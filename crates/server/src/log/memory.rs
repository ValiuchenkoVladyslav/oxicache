//! Logs within the process, for tests: they can be told to fail as brokers do.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::time::Instant;

use super::entry::{Mark, Stamp, State, now};
use super::outbox::To;
use super::settings::Names;
use super::{Error, Of, Provider, Reading, Result, Session, Standing};

/// Keeps the logs of the servers it is given to. A clone is the same one.
#[derive(Clone, Default)]
pub struct Broker(Arc<Inner>);

#[derive(Default)]
struct Inner {
    world: Mutex<World>,
    /// Notified when `world` changes.
    moved: Notify,
}

#[derive(Default)]
struct World {
    down: bool,
    /// Whoever reads gets no answer.
    hung: bool,
    /// Whoever writes is refused, long before one who reads has an answer.
    full: bool,
    /// Counts the times every connection was lost.
    era: u64,
    /// Entries are not told of, and only there for who asks.
    silent: bool,
    /// Run before someone is told where a log ends.
    at_end: Option<Box<dyn FnOnce() + Send>>,
    logs: HashMap<String, Entries>,
}

/// One log. The numbers of entries start at 1, as in NATS.
#[derive(Default)]
struct Entries {
    /// How many there were before `kept`.
    gone: u64,
    kept: Vec<(u64, Vec<u8>)>,
}

impl Entries {
    /// The number the next one gets.
    fn next(&self) -> u64 {
        self.gone + self.kept.len() as u64 + 1
    }

    /// Those from number `next` on.
    fn from(&self, next: u64) -> &[(u64, Vec<u8>)] {
        let skip = next.saturating_sub(self.gone + 1) as usize;
        &self.kept[skip.min(self.kept.len())..]
    }

    /// When number `n` was written.
    fn time(&self, n: u64) -> Option<u64> {
        let i = n.checked_sub(self.gone + 1)?;
        self.kept.get(i as usize).map(|(time, _)| *time)
    }
}

impl fmt::Debug for Broker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Broker")
    }
}

impl Broker {
    pub fn new() -> Self {
        Self::default()
    }

    fn change<T>(&self, f: impl FnOnce(&mut World) -> T) -> T {
        let out = f(&mut self.0.world.lock());
        self.0.moved.notify_waiters();
        out
    }

    /// Lose every connection, and take none while `down`.
    pub fn set_down(&self, down: bool) {
        self.change(|w| {
            w.down = down;
            w.era += 1;
        });
    }

    /// Have those who read wait, and not know why.
    pub fn set_hung(&self, hung: bool) {
        self.change(|w| w.hung = hung);
    }

    /// Take no entries, though what there is can be read.
    pub fn set_full(&self, full: bool) {
        self.change(|w| w.full = full);
    }

    /// Tell nobody of new entries: they are found by looking.
    pub fn set_silent(&self, silent: bool) {
        self.change(|w| w.silent = silent);
    }

    /// Run `f` once, before the next one who asks is told where a log ends.
    pub fn at_end(&self, f: impl FnOnce() + Send + 'static) {
        self.change(|w| w.at_end = Some(Box::new(f)));
    }

    /// Forget the last `n` entries of the general log.
    pub fn go_back(&self, n: usize) {
        self.change(|w| {
            for (name, log) in &mut w.logs {
                if name.ends_with("-general") {
                    log.kept.truncate(log.kept.len().saturating_sub(n));
                }
            }
        });
    }

    /// Have all that is there now expire.
    pub fn expire(&self) {
        self.change(|w| {
            for log in w.logs.values_mut() {
                log.gone += log.kept.len() as u64;
                log.kept.clear();
            }
        });
    }

    /// The bodies of the entries in the log called `name`.
    pub fn entries(&self, name: &str) -> Vec<Vec<u8>> {
        let w = self.0.world.lock();
        let log = w.logs.get(name);
        log.map_or(Vec::new(), |l| {
            l.kept.iter().map(|(_, b)| b.clone()).collect()
        })
    }

    /// Have `body` written to the log called `name` by somebody else.
    pub fn write(&self, name: &str, body: Vec<u8>) {
        self.change(|w| {
            let log = w.logs.entry(name.into()).or_default();
            log.kept.push((now(), body));
        });
    }
}

/// [`Broker`] as one server uses it.
pub struct Memory<'a> {
    broker: &'a Broker,
    names: &'a Names,
    stamp: Stamp,
}

impl<'a> Memory<'a> {
    pub(super) fn new(broker: &'a Broker, names: &'a Names, stamp: Stamp) -> Self {
        Self {
            broker,
            names,
            stamp,
        }
    }
}

impl Provider for Memory<'_> {
    type Session = Conn;
    const EXPIRES: bool = false;

    async fn connect(&self) -> Result<Conn> {
        let conn = Conn {
            broker: self.broker.clone(),
            names: self.names.clone(),
            stamp: self.stamp,
            era: self.broker.0.world.lock().era,
        };
        conn.with(|_| ())?;
        Ok(conn)
    }
}

#[derive(Clone)]
pub struct Conn {
    broker: Broker,
    names: Names,
    stamp: Stamp,
    era: u64,
}

impl Conn {
    fn with<T>(&self, f: impl FnOnce(&mut World) -> T) -> Result<T> {
        let mut w = self.broker.0.world.lock();
        if w.down || w.era != self.era {
            return Err(Error::Lost);
        }
        Ok(f(&mut w))
    }

    async fn answers(&self) {
        loop {
            let moved = self.broker.0.moved.notified();
            let (hung, full) = {
                let w = self.broker.0.world.lock();
                (w.hung, w.full)
            };
            if !hung {
                let long = if full { 50 } else { 0 };
                return tokio::time::sleep(Duration::from_millis(long)).await;
            }
            moved.await;
        }
    }

    fn write(&self, of: Of, rest: &[u8]) -> Result<()> {
        if self.with(|w| w.full)? {
            return Err(Error::Broker("the disk is full".into()));
        }
        let body = [&self.stamp.encode(), rest].concat();
        self.broker.write(&self.names.of(of), body);
        Ok(())
    }
}

impl Session for Conn {
    type Reading = Reader;

    async fn read(&self, of: Of) -> Result<Reader> {
        self.with(|_| ())?;
        Ok(Reader {
            name: self.names.of(of),
            conn: self.clone(),
            known: 0,
        })
    }

    async fn send(&self, to: To, keys: &[u8]) -> Result<()> {
        self.write(Of::Keys(to), keys)
    }

    async fn announce(&self, state: State) -> Result<()> {
        self.write(Of::State, &[state.encode()])
    }

    async fn last(&self, of: Of) -> Result<Option<Vec<u8>>> {
        self.with(|w| {
            let log = w.logs.get(&self.names.of(of))?;
            log.kept.last().map(|(_, body)| body.clone())
        })
    }

    async fn lost(&self) -> Error {
        loop {
            let moved = self.broker.0.moved.notified();
            if let Err(e) = self.with(|_| ()) {
                return e;
            }
            moved.await;
        }
    }
}

pub struct Reader {
    conn: Conn,
    name: String,
    /// Entries before this number are known to be there.
    known: u64,
}

impl Reading for Reader {
    async fn check(&mut self, mark: Mark) -> Result<Standing> {
        self.conn.answers().await;
        let next = mark.next.unwrap_or(1);
        self.conn.with(|w| {
            let log = w.logs.entry(self.name.clone()).or_default();
            self.known = log.next();
            let mine = log.time(next - 1);
            if log.next() < next || mine.is_some_and(|t| t != mark.time) {
                Standing::Older
            } else if log.gone + 1 > next {
                Standing::Expired
            } else {
                Standing::Good(log.next())
            }
        })
    }

    async fn find(&mut self, time: u64) -> Result<Mark> {
        if time == u64::MAX
            && let Some(f) = self.conn.with(|w| w.at_end.take())?
        {
            f();
        }
        self.conn.with(|w| {
            let log = w.logs.entry(self.name.clone()).or_default();
            let before = log.kept.partition_point(|(t, _)| *t < time);
            let next = log.gone + before as u64 + 1;
            Mark::at(next, log.time(next - 1).unwrap_or(0))
        })
    }

    async fn read(
        &mut self,
        mark: &mut Mark,
        until: Instant,
        sink: &mut impl FnMut(u64, &[u8]),
    ) -> Result<bool> {
        let broker = self.conn.broker.clone();
        loop {
            let moved = broker.0.moved.notified();
            let some = self.conn.with(|w| {
                let next = mark.next.unwrap_or(1);
                let known = if w.silent { self.known } else { u64::MAX };
                let log = w.logs.entry(self.name.clone()).or_default();
                let mut some = false;
                for (n, (time, body)) in (next.max(log.gone + 1)..known).zip(log.from(next)) {
                    sink(*time, body);
                    *mark = Mark::at(n + 1, *time);
                    some = true;
                }
                some
            })?;
            if some || tokio::time::timeout_at(until, moved).await.is_err() {
                return Ok(false);
            }
        }
    }
}
