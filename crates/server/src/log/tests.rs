//! Servers that share logs within this process, without their front ends.

use super::*;
use crate::log::memory::Broker as Memory;

fn settings(broker: &Memory) -> Settings {
    Settings {
        broker: Broker::Memory(broker.clone()),
        prefix: "t".into(),
        replicas: 1,
        queue: DEFAULT_QUEUE,
        retention: RETENTION,
    }
}

/// Each hashes keys in its own way.
fn cache() -> Arc<Cache> {
    Arc::new(Cache::for_tests(4 << 20, 2))
}

struct Server {
    cache: Arc<Cache>,
    following: Following,
}

fn starting(settings: Settings, name: &str, zone: &str) -> Starting {
    Starting::new(settings, name, zone).unwrap()
}

/// An entry of the server `name` of zone z1, that says `keys` were changed.
fn entry_of(name: &str, keys: &[&str]) -> Vec<u8> {
    let mut b = Stamp::new(name, "z1").encode().to_vec();
    keys.iter().for_each(|k| entry::push(&mut b, k.as_bytes()));
    b
}

impl Server {
    /// One that starts empty, and is ready.
    fn start(broker: &Memory, name: &str, zone: &str) -> Self {
        let cache = cache();
        let starting = starting(settings(broker), name, zone);
        assert_eq!(starting.check(None).unwrap(), None);
        let following = starting.follow(&cache, None).unwrap();
        following.back();
        let this = Self { cache, following };
        let all = |p: &Progress| p.caught_up == [true; 2] && p.said == Some(State::Back);
        assert!(this.following.shared.wait(Duration::from_secs(5), all));
        this
    }

    fn log(&self) -> &Log {
        &self.following.shared.log
    }

    fn set(&self, key: &str, value: &str) {
        self.cache.set(key.as_bytes(), value.as_bytes()).unwrap();
        self.log().changed(key.as_bytes());
    }

    fn fill(&self, key: &str, value: &str) {
        self.cache.set(key.as_bytes(), value.as_bytes()).unwrap();
        self.log().filled(key.as_bytes());
    }

    fn has(&self, key: &str) -> bool {
        self.cache.get(key.as_bytes()).is_some()
    }

    /// Store something without telling anyone.
    fn hold(&self, keys: &[&str]) {
        for key in keys {
            self.cache.set(key.as_bytes(), b"old").unwrap();
        }
    }
}

#[track_caller]
fn soon(what: &str, f: impl Fn() -> bool) {
    let end = Instant::now() + Duration::from_secs(10);
    while !f() {
        assert!(Instant::now() < end, "{what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// Long enough for what is not to happen.
fn later() {
    std::thread::sleep(Duration::from_millis(100));
}

#[test]
fn an_update_removes_the_other_copies() {
    let broker = Memory::new();
    let a = Server::start(&broker, "a", "z1");
    let b = Server::start(&broker, "b", "z1");
    let c = Server::start(&broker, "c", "z2");
    for s in [&a, &b, &c] {
        s.hold(&["k", "other"]);
    }
    a.set("k", "new");
    soon("gone elsewhere", || !b.has("k") && !c.has("k"));
    assert_eq!(a.cache.get(b"k").unwrap().value(), b"new");
    assert!(a.has("other") && b.has("other") && c.has("other"));

    // A lease on it is over as well: what it was for may be the old value.
    let guard = oxicache_core::epoch::pin();
    let oxicache_core::Leased::Won(token) = c.cache.lease_get_in(b"k", 60_000, &guard) else {
        panic!("no lease");
    };
    b.set("k", "newer");
    soon("gone where it was set first", || !a.has("k"));
    soon("the lease is over", || {
        c.log().stats.read.load(Relaxed) == 2
    });
    let ttl = oxicache_core::Ttl::NONE;
    assert_eq!(c.cache.lease_set(token, b"k", b"old", ttl), Ok(false));
    // Each is counted right after it is done.
    let (removed, sent) = (&c.log().stats.removed, &b.log().stats.sent);
    soon("counted", || {
        (removed.load(Relaxed), sent.load(Relaxed)) == (1, 1)
    });
}

/// A server is who it is in its zone: others may be called the same in theirs.
#[test]
fn a_server_hears_its_namesake_in_another_zone() {
    let broker = Memory::new();
    let a = Server::start(&broker, "s1", "z1");
    let b = Server::start(&broker, "s1", "z2");
    for (one, other) in [(&a, &b), (&b, &a)] {
        other.hold(&["k"]);
        one.set("k", "new");
        soon("gone in the other zone", || !other.has("k"));
        assert!(one.has("k"), "what it wrote itself is no news to it");
    }
    // Nor are two names alike that only read so when put together.
    assert_ne!(Stamp::new("b", "z:a"), Stamp::new("a:b", "z"));
}

#[test]
fn fills_are_logged_while_a_server_of_the_zone_is_away() {
    let broker = Memory::new();
    let fills = |s: &Server| s.log().logs_fills();
    let a = Server::start(&broker, "a", "z1");
    let b = Server::start(&broker, "b", "z1");
    let c = Server::start(&broker, "c", "z1");
    let other = Server::start(&broker, "d", "z2");
    // All of them just came back, and may be missed by clients.
    soon("others were away", || {
        fills(&a) && fills(&b) && fills(&c) && !fills(&other)
    });
    assert!(a.following.away());
    a.hold(&["k"]);
    c.hold(&["k"]);
    other.hold(&["k"]);
    b.fill("k", "1");
    soon("a and c lose it", || !a.has("k") && !c.has("k"));
    assert!(b.has("k"));
    later();
    assert!(other.has("k"), "a fill is no news in another zone");
    assert!(!fills(&other));
    assert_eq!(broker.entries("t-general").len(), 0);
}

/// Whoever is cut off from the log cannot know who leaves.
#[test]
fn fills_are_logged_while_the_log_is_down() {
    let broker = Memory::new();
    let a = Server::start(&broker, "a", "z1");
    soon("nobody else is there", || !a.log().logs_fills());
    a.fill("before", "1");
    broker.set_down(true);
    soon("lost", || !a.log().stats.up.load(Relaxed));
    a.fill("k", "1");
    let away = [
        &Stamp::new("b", "z1").encode()[..],
        &State::Away(1).encode(),
    ]
    .concat();
    broker.write("t-state-z1", away);
    broker.set_down(false);
    soon("told", || {
        broker.entries("t-zone-z1") == [entry_of("a", &["k"])]
    });
    assert!(a.log().logs_fills());
}

/// Nor can one whose broker says nothing any more, long before it is given up.
#[test]
fn fills_are_logged_while_the_broker_is_silent() {
    let broker = Memory::new();
    let a = Server::start(&broker, "a", "z1");
    for _ in 0..2 {
        soon("nobody else is there", || !a.log().logs_fills());
        broker.set_hung(true);
        let start = Instant::now();
        soon("noticed", || a.log().logs_fills());
        assert!(start.elapsed() < Duration::from_secs(5));
        assert!(a.log().stats.up.load(Relaxed));
        broker.set_hung(false);
    }
}

/// By what the state log says, how old it is, and who asks.
#[test]
fn who_is_away() {
    let hour = Some(Duration::from_secs(3600));
    let before = |d: u64| entry::now() - d * 1_000_000_000;
    let says = |state, ago, expires| {
        let mut s = driver::States::default();
        s.put(1, state, before(ago));
        assert!(!s.log_fills(1, expires), "what it says itself");
        s.log_fills(2, expires)
    };
    assert!(says(State::Away(1), 0, hour));
    assert!(says(State::Away(1), 3500, hour));
    assert!(!says(State::Away(1), 3700, hour));
    assert!(says(State::Away(1), 3700, None), "the broker says when");
    assert!(!says(State::Expired, 0, None));
    assert!(says(State::Back, 0, hour));
    assert!(says(State::Back, 50, hour), "DNS gave its old address");
    assert!(!says(State::Back, 90, hour));
    // The newest counts, and one of several is enough.
    let mut s = driver::States::default();
    s.put(1, State::Back, before(100));
    s.put(3, State::Away(1), before(100));
    assert!(s.log_fills(2, hour));
    s.put(3, State::Back, before(90));
    assert!(!s.log_fills(2, hour));
}

#[test]
fn what_was_not_delivered_is_found() {
    let broker = Memory::new();
    let a = Server::start(&broker, "a", "z1");
    let b = Server::start(&broker, "b", "z1");
    broker.set_silent(true);
    b.hold(&["k"]);
    a.set("k", "new");
    later();
    assert!(b.has("k"), "nobody told it");
    soon("the check of every second", || !b.has("k"));
}

#[test]
fn the_log_comes_back() {
    let broker = Memory::new();
    let a = Server::start(&broker, "a", "z1");
    let b = Server::start(&broker, "b", "z1");
    let up = |s: &Server| s.log().stats.up.load(Relaxed);
    assert!(up(&a) && up(&b));
    broker.set_down(true);
    soon("lost", || !up(&a) && !up(&b));
    let keys: Vec<String> = (0..5_000).map(|i| format!("k{i}")).collect();
    for key in &keys {
        b.hold(&[key]);
        a.set(key, "new");
    }
    assert_eq!(a.log().outbox.len(), keys.len());
    later();
    broker.set_down(false);
    soon("back", || up(&a) && up(&b));
    b.hold(&["fresh"]);
    let back = Instant::now();
    a.set("fresh", "new");
    soon("new entries first", || !b.has("fresh"));
    let first = back.elapsed();
    soon("the others", || keys.iter().all(|k| !b.has(k)));
    let last = back.elapsed();
    // 5,000 at 10,000 a second.
    assert!(last > Duration::from_millis(250), "{last:?}");
    assert!(last < Duration::from_secs(3), "{last:?}");
    assert!(first < last / 2, "{first:?} of {last:?}");
    // They are counted right after they are gone.
    let removed = &b.log().stats.removed;
    soon("counted", || removed.load(Relaxed) == 5_001);
    soon("sent", || a.log().outbox.len() == 0);
    assert_eq!(b.log().stats.cleared.load(Relaxed), 0);
}

/// The disks of the brokers are full, or too few of them are left to write.
#[test]
fn who_can_write_nothing_reads_all_the_same() {
    let broker = Memory::new();
    let a = Server::start(&broker, "a", "z1");
    broker.set_down(true);
    a.set("mine", "1");
    a.hold(&["k"]);
    broker.write("t-general", entry_of("b", &["k"]));
    broker.set_full(true);
    broker.set_down(false);
    soon("read", || !a.has("k"));
    assert_eq!(a.log().outbox.len(), 1);
    broker.set_full(false);
    soon("written in the end", || a.log().outbox.len() == 0);
}

#[test]
fn older_data_is_read_again() {
    let broker = Memory::new();
    let a = Server::start(&broker, "a", "z1");
    let b = Server::start(&broker, "b", "z1");
    for i in 0..10 {
        a.set(&format!("k{i}"), "1");
        soon("sent", || a.log().outbox.len() == 0);
    }
    soon("read", || b.log().stats.read.load(Relaxed) == 10);
    // The brokers lose the last three, and more are written in their place while
    // nobody listens.
    broker.set_down(true);
    broker.go_back(3);
    b.hold(&["x0", "x1", "x2", "x3", "y"]);
    for i in 0..4 {
        broker.write("t-general", entry_of("a", &[&format!("x{i}")]));
    }
    broker.set_down(false);
    soon("all four", || (0..4).all(|i| !b.has(&format!("x{i}"))));
    assert!(b.has("y"));
    assert_eq!(b.log().stats.cleared.load(Relaxed), 0);
}

#[test]
fn what_expired_unread_empties_the_cache() {
    let broker = Memory::new();
    let a = Server::start(&broker, "a", "z1");
    let b = Server::start(&broker, "b", "z1");
    b.hold(&["k", "other"]);
    // Read before it expired: nothing was missed.
    a.set("k", "1");
    soon("read", || !b.has("k"));
    broker.expire();
    std::thread::sleep(Duration::from_millis(1_200));
    assert!(b.has("other"));

    broker.set_down(true);
    broker.write("t-general", entry_of("a", &[]));
    broker.expire();
    broker.set_down(false);
    soon("emptied", || !b.has("other"));
    soon("counted", || b.log().stats.cleared.load(Relaxed) == 1);
    b.hold(&["again"]);
    later();
    assert!(b.has("again"), "once");
}

#[test]
fn what_is_written_while_the_cache_is_emptied_is_not_missed() {
    let broker = Memory::new();
    let b = Server::start(&broker, "b", "z1");
    b.hold(&["first", "other"]);
    broker.write("t-general", entry_of("a", &["first"]));
    soon("read", || !b.has("first"));
    broker.set_down(true);
    broker.write("t-general", entry_of("a", &["nothing"]));
    broker.expire();
    // Another server changes a key that this one has just stored.
    let (cache, to) = (b.cache.clone(), broker.clone());
    broker.at_end(move || {
        cache.set(b"k", b"old").unwrap();
        to.write("t-general", entry_of("a", &["k"]));
    });
    broker.set_down(false);
    soon("emptied", || !b.has("other"));
    soon("deleted", || !b.has("k"));
}

#[test]
fn a_full_queue_drops_and_counts() {
    let broker = Memory::new();
    broker.set_down(true);
    let mut settings = settings(&broker);
    settings.queue = 16 << 10;
    let following = starting(settings, "a", "z1").follow(&cache(), None);
    let log = following.unwrap().log();
    for i in 0..10_000u64 {
        log.changed(&i.to_le_bytes());
    }
    let (kept, dropped) = (log.outbox.len() as u64, log.outbox.dropped());
    assert_eq!(kept + dropped, 10_000);
    // Some 18 bytes each.
    assert!((800..=910).contains(&kept), "{kept}");
}

#[test]
fn entries_of_another_version() {
    let broker = Memory::new();
    let a = Server::start(&broker, "a", "z1");
    let b = Server::start(&broker, "b", "z1");
    // One that runs ignores them.
    a.hold(&["k"]);
    let mut foreign = entry_of("c", &["k"]);
    foreign[0] += 1;
    broker.write("t-general", foreign.clone());
    broker.write("t-general", b"no entry".to_vec());
    soon("counted", || a.log().stats.foreign.load(Relaxed) == 2);
    b.set("other", "1");
    soon("the next one", || a.log().stats.read.load(Relaxed) == 1);
    assert!(a.has("k"));

    // One that starts does not get that far, whichever log they are in.
    for log in ["t-general", "t-zone-z1", "t-state-z1"] {
        let broker = Memory::new();
        broker.write(log, foreign.clone());
        broker.write("t-state-z2", foreign.clone());
        let check = |zone| starting(settings(&broker), "a", zone).check(None);
        assert!(matches!(check("z1"), Err(Error::Setup(_))), "{log}");
        assert_eq!(check("z3").is_ok(), log != "t-general");
    }
}

/// Of any length that a cache takes, and more of them than a message does.
#[test]
fn long_keys_are_told_of() {
    let broker = Memory::new();
    let a = Server::start(&broker, "a", "z1");
    let b = Server::start(&broker, "b", "z2");
    let keys: Vec<_> = (0..20).map(|i| format!("{i:0>65535}")).collect();
    let too_long = "k".repeat(MAX_KEY + 1);
    for key in &keys {
        b.hold(&[key]);
        a.log().changed(key.as_bytes());
        a.log().changed(too_long.as_bytes());
    }
    soon("all gone", || !keys.iter().any(|k| b.has(k)));
    // They are counted right after they are gone.
    soon("counted", || b.log().stats.read.load(Relaxed) == 20);
    let entries = broker.entries("t-general");
    assert!(entries.len() >= 5);
    let most = Stamp::LEN + outbox::MOST_BYTES;
    assert!(entries.iter().all(|e| e.len() <= most));
}

/// `s` leaves with its cache, and returns when `f` is done. How it does: with the
/// entries it had, or empty.
fn restart(broker: &Memory, s: Server, name: &str, f: impl FnOnce()) -> (Server, bool) {
    let Server { cache, following } = s;
    assert!(following.away());
    let note = following.finish();
    // Stands for the snapshot: nobody else has it any more.
    assert_eq!(Arc::strong_count(&cache), 1);
    f();
    let starting = starting(settings(broker), name, "z1");
    let from = starting.check(Some(&note)).unwrap();
    let (cache, kept) = match from {
        Some(_) => (cache, true),
        None => (self::cache(), false),
    };
    let following = starting.follow(&cache, from).unwrap();
    (Server { cache, following }, kept)
}

#[test]
fn a_server_returns_with_what_is_still_right() {
    let broker = Memory::new();
    let a = Server::start(&broker, "a", "z1");
    let b = Server::start(&broker, "b", "z1");
    let c = Server::start(&broker, "c", "z2");
    let keys = ["updated here", "updated there", "filled", "same"];
    a.hold(&keys);
    c.hold(&["last"]);
    a.set("last", "1");
    let (a, kept) = restart(&broker, a, "a", || {
        soon("what it had left to say", || !c.has("last"));
        b.set("updated here", "2");
        c.set("updated there", "2");
        b.fill("filled", "2");
        soon("sent", || {
            b.log().outbox.len() == 0 && c.log().outbox.len() == 0
        });
    });
    // Before it listens.
    assert!(kept);
    assert!(!keys[..3].iter().any(|k| a.has(k)));
    assert!(a.has("same") && a.has("last"));
    // The others go on until it says so.
    let said = || broker.entries("t-state-z1").last().unwrap().clone();
    let state = State::decode(&said()[Stamp::LEN..]);
    assert!(matches!(state, Some(State::Away(_))), "{state:?}");
    a.following.back();
    soon("back", || {
        State::decode(&said()[Stamp::LEN..]) == Some(State::Back)
    });
}

#[test]
fn a_server_returns_empty() {
    // What it missed expired.
    let broker = Memory::new();
    let a = Server::start(&broker, "a", "z1");
    let (_, kept) = restart(&broker, a, "a", || broker.expire());
    assert!(!kept);

    // The brokers lost what it had read, and maybe more.
    let a = Server::start(&broker, "a", "z1");
    a.set("k", "1");
    soon("sent", || a.log().outbox.len() == 0);
    soon("read", || broker.entries("t-general").len() == 1);
    std::thread::sleep(Duration::from_millis(100));
    let (_, kept) = restart(&broker, a, "a", || broker.go_back(1));
    assert!(!kept);

    // The note is of another server, or of none.
    let a = Server::start(&broker, "a", "z1");
    let (_, kept) = restart(&broker, a, "b", || ());
    assert!(!kept);
    let start = starting(settings(&broker), "a", "z1");
    assert_eq!(start.check(Some(b"")).unwrap(), None);

    // Others take it to be there.
    let a = Server::start(&broker, "a", "z1");
    let back = [a.following.shared.stamp.encode().to_vec(), vec![2]].concat();
    let (_, kept) = restart(&broker, a, "a", || broker.write("t-state-z1", back));
    assert!(!kept);
}

/// It loaded its snapshot, and then the broker does not say what changed since.
#[test]
fn a_server_that_cannot_read_what_it_missed_is_empty() {
    let broker = Memory::new();
    let a = Server::start(&broker, "a", "z1");
    let b = Server::start(&broker, "b", "z1");
    a.hold(&["changed", "same"]);
    let Server { cache, following } = a;
    assert!(following.away());
    let note = following.finish();
    b.set("changed", "2");
    soon("sent", || b.log().outbox.len() == 0);
    let starting = starting(settings(&broker), "a", "z1");
    let from = starting.check(Some(&note)).unwrap();
    assert!(from.is_some());
    broker.set_hung(true);
    let following = starting.follow(&cache, from).unwrap();
    let a = Server { cache, following };
    assert!(!a.has("changed") && !a.has("same"));
    // It hears of what is changed from then on.
    broker.set_hung(false);
    a.following.back();
    a.hold(&["later"]);
    b.set("later", "2");
    soon("read", || !a.has("later"));
}

/// The directory of its snapshot is gone for one start, and back for the next, with
/// what an earlier one left there.
#[test]
fn a_snapshot_that_was_not_seen_is_no_good_later() {
    let broker = Memory::new();
    let b = Server::start(&broker, "b", "z1");
    for serves in [false, true] {
        let a = Server::start(&broker, "a", "z1");
        a.hold(&["k"]);
        assert!(a.following.away());
        let note = a.following.finish();
        let starting = || starting(settings(&broker), "a", "z1");
        // It would be good, as often as it is looked at.
        assert!(starting().check(Some(&note)).unwrap().is_some());

        let unseen = starting();
        unseen.check_unseen().unwrap();
        // One that ends before it serves has nobody told more than that.
        if serves {
            let cache = cache();
            let following = unseen.follow(&cache, None).unwrap();
            let a = Server { cache, following };
            a.following.back();
            a.set("k", "new");
            b.fill("other", "1");
            a.following.finish();
        }
        assert_eq!(starting().check(Some(&note)).unwrap(), None);
    }
}

/// Its volume is missing for one start, which finds the empty directory below it, and
/// keeps a snapshot there. The next one finds what was left before that.
#[test]
fn a_snapshot_is_no_good_once_a_later_one_was_kept() {
    let broker = Memory::new();
    let b = Server::start(&broker, "b", "z1");
    let starting = || starting(settings(&broker), "a", "z1");
    let leave = |a: Server| {
        assert!(a.following.away());
        a.following.finish()
    };
    let mut notes = Vec::new();
    for value in ["1", "2", "3"] {
        // It is told of no snapshot.
        let a = Server::start(&broker, "a", "z1");
        a.set("k", value);
        notes.push(leave(a));
    }
    let last = notes.pop().unwrap();
    for note in &notes {
        assert_eq!(starting().check(Some(note)).unwrap(), None);
    }
    // The last one is not worse for it, however often it is looked at.
    let from = starting().check(Some(&last)).unwrap();
    assert!(from.is_some());
    assert_eq!(starting().check(Some(&last)).unwrap(), from);

    // Nor if that start fails before it serves, and keeps what it loaded once more.
    b.set("other", "1");
    soon("sent", || b.log().outbox.len() == 0);
    let again = starting().follow(&cache(), from).unwrap().finish();
    assert_ne!(again, last, "it read on");
    let from = starting().check(Some(&again)).unwrap();
    assert!(from.is_some());

    // One that serves leaves another.
    let cache = cache();
    let following = starting().follow(&cache, from).unwrap();
    following.back();
    let newest = leave(Server { cache, following });
    assert_eq!(starting().check(Some(&again)).unwrap(), None);
    assert!(starting().check(Some(&newest)).unwrap().is_some());
}

/// Nothing may be served then. As nothing was, the snapshot stays good.
#[test]
fn a_snapshot_is_not_given_up_without_the_log() {
    let fail: [fn(&Memory, bool); 2] = [Memory::set_down, Memory::set_full];
    std::thread::scope(|s| {
        for fail in fail {
            s.spawn(move || {
                let broker = Memory::new();
                let a = Server::start(&broker, "a", "z1");
                assert!(a.following.away());
                let note = a.following.finish();
                let starting = starting(settings(&broker), "a", "z1");
                fail(&broker, true);
                let start = Instant::now();
                let unseen = starting.check_unseen();
                assert!(matches!(unseen, Err(Error::Lost | Error::Broker(_))));
                assert!(start.elapsed() < REACH + Duration::from_secs(1));
                fail(&broker, false);
                assert!(starting.check(Some(&note)).unwrap().is_some());
            });
        }
    });
}

/// As one does that stops only once its successor serves, which waits for it at the
/// snapshot unless it cannot get there.
#[test]
fn another_of_its_name_does_not_have_a_server_be_away() {
    let broker = Memory::new();
    let a = Server::start(&broker, "a", "z1");
    let away = [
        &a.following.shared.stamp.encode()[..],
        &State::Away(1).encode(),
    ]
    .concat();
    let says = |is: fn(State) -> bool| {
        let all = broker.entries("t-state-z1");
        State::decode(&all.last().unwrap()[Stamp::LEN..]).is_some_and(is)
    };
    let (is_away, is_back) = (|s| matches!(s, State::Away(_)), |s| s == State::Back);
    for down in [false, true] {
        broker.set_down(down);
        broker.write("t-state-z1", away.clone());
        assert!(says(is_away));
        broker.set_down(false);
        soon("it is back all the same", || says(is_back));
    }
    // Not when it leaves itself.
    assert!(a.following.away());
    later();
    assert!(says(is_away));
}

#[test]
fn a_server_starts_and_leaves_without_the_log() {
    let broker = Memory::new();
    broker.set_down(true);
    let starting = starting(settings(&broker), "a", "z1");
    let start = Instant::now();
    assert_eq!(starting.check(None).unwrap(), None);
    assert!(start.elapsed() < REACH + Duration::from_secs(1));
    let following = starting.follow(&cache(), None).unwrap();
    following.back();
    let log = following.log();
    assert!(log.logs_fills(), "who knows");
    let start = Instant::now();
    assert!(!following.away());
    assert!(start.elapsed() < ANNOUNCE + Duration::from_secs(1));
    // With nothing left to send it does not wait for the log.
    let start = Instant::now();
    following.finish();
    assert!(start.elapsed() < Duration::from_secs(1));
}

/// A server is told to leave in the same moment as a broker dies.
#[test]
fn who_leaves_waits_for_the_log_to_come_back() {
    let broker = Memory::new();
    let a = Server::start(&broker, "a", "z1");
    assert!(a.following.away());
    broker.set_down(true);
    a.set("k", "new");
    let before = broker.entries("t-general").len();
    let back = broker.clone();
    let brokers = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_secs(15));
        back.set_down(false);
    });
    a.following.finish();
    assert_eq!(broker.entries("t-general").len(), before + 1);
    brokers.join().unwrap();
}

/// As a name does that no DNS server answers for.
#[test]
fn what_blocks_a_thread_is_not_waited_for() {
    let start = Instant::now();
    let rt = runtime().unwrap();
    rt.block_on(async {
        tokio::task::spawn_blocking(|| std::thread::sleep(Duration::from_secs(5)));
    });
    drop(rt);
    assert!(start.elapsed() < Duration::from_secs(4));
}
