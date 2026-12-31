//! What a server does with the log, whatever keeps it: how it starts
//! ([`look`]), and then sessions, one after the other ([`run`]).

use std::cell::Cell;
use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

use oxicache_core::{epoch, flush_thread_cache};
use tokio::sync::{Notify, watch};
use tokio::time::{Instant, MissedTickBehavior, interval, sleep, timeout, timeout_at};
use tokio::{join, select, try_join};
use tracing::{error, info, warn};

use super::entry::{self, Mark, Marks, Stamp, State, nanos, now};
use super::outbox::{MOST_KEYS, Outbox, Taken, To};
use super::{Error, Of, Orders, Provider, Reading, Result, Session, Shared, Standing};

/// By how much the clocks of servers and brokers may differ.
pub const SKEW: Duration = Duration::from_secs(10);
/// Between two attempts to connect.
pub const PAUSE: Duration = Duration::from_millis(250);

/// For a connection to be there, its logs looked at included.
const CONNECT: Duration = Duration::from_secs(10);
/// For entries to be written, or a question about a log to be answered.
const ANSWER: Duration = Duration::from_secs(10);
/// Between two looks at whether all was read.
const CHECK: Duration = Duration::from_secs(1);
/// The same of the state log.
const CHECK_STATE: Duration = Duration::from_millis(500);
/// How much later than it should a broker answers that may never do so again.
const SILENT: Duration = Duration::from_millis(250);
/// By the time the clients of one that leaves come here, it was heard, or it is known
/// that nobody is.
const _: () = {
    assert!(CHECK_STATE.as_millis() + SILENT.as_millis() < super::NOTICE.as_millis());
};
/// How long entries are gathered after the first one.
const LINGER: Duration = Duration::from_millis(5);
/// Late keys are sent this often, and this many at a time: 10,000 a second.
const LATE_EVERY: Duration = Duration::from_millis(100);
const LATE_MOST: usize = 1000;
/// How long fills are still logged once a server is back: clients that ping it
/// every 15 s, and are given its old address by DNS for 30 s, may not have noticed
/// yet.
const AFTER_BACK: Duration = Duration::from_secs(60);
/// Bytes of keys to delete from the cache, before more are read.
const ENOUGH: usize = 256 << 10;
/// The least time between two complaints about the same.
const COMPLAIN: Duration = Duration::from_secs(30);

async fn answer<T>(f: impl Future<Output = Result<T>>) -> Result<T> {
    timeout(ANSWER, f).await.unwrap_or(Err(Error::Timeout))
}

/// What a starting server knows of the snapshot that was left for it.
#[derive(Clone, Copy)]
pub enum Left {
    /// There is none, or none that was kept with this log.
    Nothing,
    Snapshot(Marks),
    /// It cannot get there. What it does not see, a later start may find.
    Unseen,
}

/// See [`Starting::check`](super::Starting::check), and
/// [`Starting::check_unseen`](super::Starting::check_unseen).
pub async fn look<P: Provider>(
    p: &P,
    stamp: Stamp,
    retention: Duration,
    snapshot: Left,
) -> Result<Option<Marks>> {
    let s = p.connect().await?;
    for of in Of::ALL {
        if let Some(body) = s.last(of).await?
            && Stamp::decode(&body).is_none()
        {
            return Err(another_version(of));
        }
    }
    let marks = match snapshot {
        Left::Nothing => return Ok(None),
        // Before it changes anything: a snapshot is good only while the last word is
        // the "away" it was kept with, and no server is told later of what it wrote
        // itself.
        Left::Unseen => return s.announce(State::Back).await.map(|()| None),
        Left::Snapshot(marks) => marks,
    };
    let empty = |why: &str| {
        warn!("starting empty: {why}");
        Ok(None)
    };
    let mut states = States::default();
    states.read_all(&mut s.read(Of::State).await?).await?;
    let said = states.of.get(&stamp.writer);
    match said.filter(|s| age(s.time) < retention).map(|s| s.state) {
        Some(State::Away(snapshot)) if snapshot == marks.snapshot => {}
        Some(State::Away(_)) => return empty("this server left a later snapshot than this one"),
        _ => return empty("the zone does not know this server to be away any more"),
    }
    // It lasts as long again: the entries have yet to be loaded.
    s.announce(State::Away(marks.snapshot)).await?;
    for to in To::ALL {
        let mark = marks[to];
        let standing = match mark.next {
            Some(_) => s.read(Of::Keys(to)).await?.check(mark).await?,
            None if age(mark.time) < retention => Standing::Good(0),
            None => Standing::Expired,
        };
        match standing {
            Standing::Good(_) => {}
            Standing::Older => return empty("the broker lost entries of the log"),
            Standing::Expired => return empty("log entries expired unread"),
        }
    }
    Ok(Some(marks))
}

fn another_version(of: Of) -> Error {
    Error::Setup(format!(
        "the {of} log has entries of another version of oxicache, which cannot share one with \
         this: choose another --log-prefix"
    ))
}

/// How long ago `time` was.
fn age(time: u64) -> Duration {
    Duration::from_nanos(now().saturating_sub(time))
}

/// Take part in the log until nobody is left to give `orders`.
pub async fn run<P: Provider>(p: &P, shared: &Shared, orders: watch::Receiver<Orders>) {
    let sessions = async {
        let mut complained: Option<Instant> = None;
        loop {
            let Err(e) = session(p, shared, &orders).await;
            let was_up = shared.log.stats.up.swap(false, Relaxed);
            // Who leaves from now on is not heard.
            shared.log.fills.store(true, Relaxed);
            if was_up {
                warn!("the invalidation log is lost, connecting again: {e}");
                complained = Some(Instant::now());
            } else if complained.is_none_or(|t| t.elapsed() > COMPLAIN) {
                error!("no invalidation log, trying on: {e}");
                complained = Some(Instant::now());
            }
            sleep(PAUSE).await;
        }
    };
    let mut told = orders.clone();
    let ended = async { while told.changed().await.is_ok() {} };
    select! {
        () = sessions => {}
        () = count_dropped(&shared.log.outbox) => {}
        () = free() => {}
        () = ended => {}
    }
}

/// Say so when entries are dropped.
async fn count_dropped(outbox: &Outbox) {
    let mut told = 0;
    loop {
        let dropped = outbox.dropped();
        if dropped > told {
            error!(
                keys = dropped - told,
                total = dropped,
                "the queue for the invalidation log is full, keys are dropped: other servers \
                 keep old values until their TTL ends"
            );
            told = dropped;
            sleep(COMPLAIN).await;
        }
        sleep(CHECK).await;
    }
}

/// Free what was removed from the cache. The last of it, and the chunks cached for
/// this thread, would be kept until it removes more, which may be never.
async fn free() {
    loop {
        sleep(CHECK).await;
        // What a flush seals is freed two epochs on.
        for _ in 0..3 {
            epoch::pin().flush();
        }
        flush_thread_cache();
    }
}

/// Read and send over one connection until something fails.
async fn session<P: Provider>(
    p: &P,
    shared: &Shared,
    orders: &watch::Receiver<Orders>,
) -> Result<Infallible> {
    let s = timeout(CONNECT, p.connect())
        .await
        .unwrap_or(Err(Error::Timeout))?;
    let general = answer(s.read(Of::Keys(To::General))).await?;
    let zone = answer(s.read(Of::Keys(To::Zone))).await?;
    let state = answer(s.read(Of::State)).await?;
    shared.log.outbox.grow_late();
    // Each of the three once it knows how its log stands.
    let unready = Cell::new(3);
    let ready = || {
        unready.set(unready.get() - 1);
        if unready.get() == 0 {
            shared.log.stats.up.store(true, Relaxed);
            info!("invalidation log connected");
        }
    };
    let belied = Notify::new();
    try_join!(
        keys(general, To::General, shared, ready),
        keys(zone, To::Zone, shared, ready),
        states::<P>(state, shared, ready, &belied),
        still_reading(send(&s, &shared.log, orders.clone())),
        still_reading(announce(&s, shared, orders.clone(), &belied)),
        async { Err::<Infallible, _>(s.lost().await) },
    )
    .map(|(never, ..)| never)
}

/// A broker with a full disk, or without its replicas, takes nothing and says so at
/// once. What others wrote before is there to be read all the same, which needs time.
async fn still_reading<T>(writes: impl Future<Output = Result<T>>) -> Result<T> {
    let failed = writes.await;
    // One that did not answer has given it already.
    if matches!(failed, Err(Error::Broker(_))) {
        sleep(CHECK).await;
    }
    failed
}

/// Delete from the cache what the log `to` says was changed.
async fn keys(
    mut reading: impl Reading,
    to: To,
    shared: &Shared,
    ready: impl Fn(),
) -> Result<Infallible> {
    let log = &shared.log;
    let current = &log.stats.current[to as usize];
    let mut ready = Some(ready);
    let mut foreign = Foreign::default();
    let mut mark = shared.progress.lock().marks[to];
    // Times in a row that the log was not as it was found just before.
    let mut odd = 0;
    loop {
        let asked = now();
        if mark.next.is_none() {
            // Whatever was missed was so since then.
            if age(current.load(Relaxed)) > shared.retention {
                clear(shared, to);
            }
            mark = answer(reading.find(mark.time)).await?;
        }
        let all = match answer(reading.check(mark)).await? {
            Standing::Good(next) => {
                odd = 0;
                next
            }
            Standing::Older => {
                let of = Of::Keys(to);
                odd += 1;
                if odd > 2 {
                    return Err(Error::Broker(format!("the {of} log keeps changing")));
                }
                warn!("the {of} log went back to older data, reading it again");
                mark = Mark::since(mark.time.saturating_sub(nanos(SKEW)));
                continue;
            }
            Standing::Expired => {
                // First where the log ends: what is written from then on is read, and
                // what was before goes with the cache.
                mark = answer(reading.find(u64::MAX)).await?;
                clear(shared, to);
                continue;
            }
        };
        if let Some(ready) = ready.take() {
            ready();
        }
        let until = Instant::now() + CHECK;
        let mut asked = Some(asked);
        loop {
            if mark.next.is_some_and(|n| n >= all)
                && let Some(asked) = asked.take()
            {
                current.store(asked, Relaxed);
                shared.change(|p| p.caught_up[to as usize] = true);
            }
            let mut changed = Vec::new();
            let mut sink = |_, body: &[u8]| match Stamp::decode(body) {
                Some((s, _)) if s == shared.stamp => {}
                Some((_, theirs)) => {
                    let keys = entry::keys(theirs);
                    keys.for_each(|key| entry::push(&mut changed, key));
                    if changed.len() >= ENOUGH {
                        remove(shared, &mut changed);
                    }
                }
                None => foreign.count(shared, Of::Keys(to)),
            };
            let read = reading.read(&mut mark, until, &mut sink).await;
            remove(shared, &mut changed);
            shared.progress.lock().marks[to] = mark;
            if read? || Instant::now() >= until {
                break;
            }
        }
    }
}

/// Delete the `changed` keys from the cache.
fn remove(shared: &Shared, changed: &mut Vec<u8>) {
    let mut n = 0;
    let keys = entry::keys(changed).inspect(|_| n += 1);
    let removed = shared.cache.invalidate(keys);
    shared.log.stats.read.fetch_add(n, Relaxed);
    shared.log.stats.removed.fetch_add(removed as u64, Relaxed);
    changed.clear();
}

/// Empty the cache, since what it should have lost cannot be known.
fn clear(shared: &Shared, to: To) {
    let entries = shared.cache.del_all();
    shared.log.stats.cleared.fetch_add(1, Relaxed);
    warn!(
        entries,
        "cache emptied: entries of the {} log expired before they were read",
        Of::Keys(to)
    );
}

/// Messages this server cannot use.
#[derive(Default)]
struct Foreign(Option<Instant>);

impl Foreign {
    fn count(&mut self, shared: &Shared, of: Of) {
        shared.log.stats.foreign.fetch_add(1, Relaxed);
        if self.0.is_none_or(|t| t.elapsed() > COMPLAIN) {
            self.0 = Some(Instant::now());
            error!("ignoring messages in the {of} log that another version of oxicache wrote");
        }
    }
}

/// What the servers of the zone said last, by [`Stamp::writer`].
#[derive(Default)]
pub struct States {
    of: HashMap<u64, Said>,
}

struct Said {
    state: State,
    /// By the broker's clock.
    time: u64,
    heard: Instant,
}

impl States {
    pub fn put(&mut self, writer: u64, state: State, time: u64) {
        let heard = Instant::now();
        self.of.insert(writer, Said { state, time, heard });
    }

    /// What `writer` said, which is forgotten.
    fn take(&mut self, writer: u64) -> Option<State> {
        self.of.remove(&writer).map(|s| s.state)
    }

    /// Whether what `me` stores for others is to be logged.
    pub fn log_fills(&self, me: u64, expires: Option<Duration>) -> bool {
        self.of.iter().any(|(&writer, s)| {
            writer != me
                && match s.state {
                    State::Expired => false,
                    State::Away(_) => expires.is_none_or(|most| age(s.time) < most + SKEW),
                    // Read long after it was written, it is over.
                    State::Back => {
                        s.heard.elapsed() < AFTER_BACK && age(s.time) < AFTER_BACK + SKEW
                    }
                }
        })
    }

    /// Everything the log has. Fails on what another version wrote.
    async fn read_all(&mut self, reading: &mut impl Reading) -> Result<()> {
        'again: loop {
            self.of.clear();
            let mut mark = reading.find(0).await?;
            let Standing::Good(all) = reading.check(mark).await? else {
                continue;
            };
            let mut foreign = false;
            while mark.next.is_some_and(|n| n < all) {
                let until = Instant::now() + CHECK;
                let again = reading
                    .read(
                        &mut mark,
                        until,
                        &mut |time, body| match Stamp::decode(body) {
                            Some((s, rest)) => {
                                if let Some(state) = State::decode(rest) {
                                    self.put(s.writer, state, time);
                                }
                            }
                            None => foreign = true,
                        },
                    )
                    .await?;
                if again {
                    continue 'again;
                }
            }
            return if foreign {
                Err(another_version(Of::State))
            } else {
                Ok(())
            };
        }
    }
}

/// Keep [`Log::fills`](super::Log::fills) as the state log says, and notify `belied`
/// when that has this server be away.
async fn states<P: Provider>(
    mut reading: impl Reading,
    shared: &Shared,
    ready: impl Fn(),
    belied: &Notify,
) -> Result<Infallible> {
    let me = shared.stamp;
    let expires = (!P::EXPIRES).then_some(shared.retention);
    let mut ready = Some(ready);
    let mut foreign = Foreign::default();
    let mut states = States::default();
    // As the zone was last heard to be. A broker that is far away may be late each
    // time, which is not to be told.
    let mut told = shared.log.fills.load(Relaxed);
    let late = || shared.log.fills.store(true, Relaxed);
    let mut mark = answer(reading.find(0)).await?;
    let mut until = Instant::now();
    loop {
        let check = answer(reading.check(mark));
        let Standing::Good(all) = or_after(until + SILENT, check, late).await? else {
            // It is short: from the start.
            states.of.clear();
            mark = answer(reading.find(0)).await?;
            continue;
        };
        until = Instant::now() + CHECK_STATE;
        loop {
            // Not while there is more of it to read: a "back" may follow.
            if mark.next.is_some_and(|n| n >= all) {
                let fills = states.log_fills(me.writer, expires);
                shared.log.fills.store(fills, Relaxed);
                if told != fills {
                    info!(fills, "logging fills: changed");
                    told = fills;
                }
                if let Some(State::Away(_)) = states.take(me.writer) {
                    belied.notify_one();
                }
                if let Some(ready) = ready.take() {
                    ready();
                }
            }
            let mut sink = |time, body: &[u8]| {
                let said = Stamp::decode(body).and_then(|(s, b)| Some((s, State::decode(b)?)));
                match said {
                    Some((s, state)) => states.put(s.writer, state, time),
                    None => foreign.count(shared, Of::State),
                }
            };
            let read = reading.read(&mut mark, until, &mut sink);
            let again = or_after(until + SILENT, read, late).await?;
            if again || Instant::now() >= until {
                break;
            }
        }
    }
}

/// Wait for `f`, and do `late` if that takes longer than until `end`.
async fn or_after<T>(end: Instant, f: impl Future<Output = T>, late: impl FnOnce()) -> T {
    let mut f = std::pin::pin!(f);
    if let Ok(done) = timeout_at(end, &mut f).await {
        return done;
    }
    late();
    f.await
}

/// Write what the workers put in the outbox.
async fn send(
    s: &impl Session,
    log: &super::Log,
    orders: watch::Receiver<Orders>,
) -> Result<Infallible> {
    let outbox = &log.outbox;
    // How many of `most` it has not written, as there were no more.
    let write = async |taken: &mut Taken<'_>, mut most: usize| {
        while most > 0 && !taken.is_empty() {
            let to = taken.to();
            answer(s.send(to, taken.next(most))).await?;
            let n = taken.written();
            log.stats.sent.fetch_add(n as u64, Relaxed);
            most -= n;
        }
        Ok::<_, Error>(most)
    };
    let mut late = To::ALL.map(|to| outbox.take_late(to, 0));
    let mut tick = interval(LATE_EVERY);
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        let due = select! {
            biased;
            _ = tick.tick() => true,
            () = outbox.arrived() => {
                sleep(LINGER).await;
                false
            }
        };
        outbox.look();
        let [mut general, mut zone] = To::ALL.map(|to| outbox.take(to));
        // One of them may be refused for as long as the other is not.
        let (general, zone) = join!(
            write(&mut general, usize::MAX),
            write(&mut zone, usize::MAX)
        );
        general.and(zone)?;
        if due {
            let flush = orders.borrow().flush;
            for (to, late) in To::ALL.into_iter().zip(&mut late) {
                let mut most = if flush { usize::MAX } else { LATE_MOST };
                while most > 0 {
                    if late.is_empty() {
                        *late = outbox.take_late(to, most.min(MOST_KEYS));
                    }
                    if late.is_empty() {
                        break;
                    }
                    most = write(late, most).await?;
                }
            }
        }
    }
}

/// Tell the zone what this server is to say. That it is back is said again when it is
/// `belied`: by one of its name that stopped only now, or by brokers that lost it. The
/// snapshot of that "away" would pass for a good one.
async fn announce(
    s: &impl Session,
    shared: &Shared,
    mut orders: watch::Receiver<Orders>,
    belied: &Notify,
) -> Result<Infallible> {
    loop {
        let say = orders.borrow_and_update().say;
        if let Some(state) = say
            && shared.progress.lock().said != say
        {
            answer(s.announce(state)).await?;
            shared.change(|p| p.said = say);
        }
        select! {
            changed = orders.changed() => if changed.is_err() {
                std::future::pending::<()>().await;
            },
            () = belied.notified() => if say == Some(State::Back) {
                shared.change(|p| p.said = None);
            },
        }
    }
}
