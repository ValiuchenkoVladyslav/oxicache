use std::cell::Cell;
use std::os::unix::fs::PermissionsExt;
use std::time::{Duration, Instant};

use super::*;

/// Saves empty the slab all tests of the process share and look at its
/// size, so one at a time.
static TESTS: Mutex<()> = Mutex::new(());

thread_local! {
    /// How much longer than it does a save on this thread is to take.
    pub static SAVE_TAKES: Cell<Duration> = const { Cell::new(Duration::ZERO) };
}

/// Whatever the size of the kernel's pages, and in whatever order the threads
/// read, each page of the file is given back once, when all of it was read.
#[test]
fn a_page_goes_with_the_last_that_is_read_of_it() {
    // Chunks as long as most are, short ones, one read in parts that end
    // anywhere, and a part that is empty.
    let mut ends = vec![0];
    for len in [
        260 << 10,
        4 << 10,
        0,
        8 << 10,
        100_001,
        70_000,
        3,
        9_188,
        264 << 10,
    ] {
        ends.push(ends.last().unwrap() + len);
    }
    let reads: Vec<_> = ends.windows(2).map(|w| w[0]..w[1]).collect();
    let len = *ends.last().unwrap();
    for size in [4 << 10, 16 << 10, 64 << 10] {
        for step in [1, 2, 5, 7] {
            let pages = Pages::new(size);
            let (mut read, mut gone) = (Vec::new(), 0);
            for i in 0..reads.len() {
                let r = reads[i * step % reads.len()].clone();
                let out = pages.read(r.start, r.end);
                read.push(r);
                if out.is_empty() {
                    continue;
                }
                let of_it =
                    |r: &Range<u64>| r.end.min(out.end).saturating_sub(r.start.max(out.start));
                let ready: u64 = read.iter().map(of_it).sum();
                assert_eq!(ready, out.end - out.start, "{out:?} of {read:?}");
                gone += ready;
            }
            assert_eq!(gone, len - len % size as u64, "pages of {size}");
        }
    }
}

struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Self {
        let d = std::env::temp_dir().join(format!("oxicache-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir(&d).unwrap();
        Self(d)
    }

    fn file(&self) -> PathBuf {
        self.0.join("snapshot")
    }

    /// Files other than the lock.
    fn files(&self) -> usize {
        std::fs::read_dir(&self.0).unwrap().count() - 1
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn key(i: usize) -> Vec<u8> {
    format!("key:{i}").into_bytes()
}

fn value(i: usize) -> Vec<u8> {
    // Some of every kind: empty, magazine classes, larger ones, pages of
    // their own, and longer than a chunk.
    let len = match i % 1000 {
        0 => 70_000 + i,
        1 => CHUNK + 12_345 + i,
        2..20 => 2_000 + i,
        20 => 0,
        n => n,
    };
    (0..len).map(|j| (i + j) as u8).collect()
}

fn hold(d: &Dir) -> Snapshot {
    let start = Instant::now();
    loop {
        if let Some(s) = Snapshot::hold(&d.file()).unwrap() {
            return s;
        }
        // A process another test starts has a copy of the lock that was let
        // go of, until it runs its program.
        assert!(start.elapsed() < Duration::from_secs(10), "free");
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn take(d: &Dir) -> File {
    hold(d).take().unwrap().expect("a snapshot")
}

/// A cache filled from the snapshot, and what loading it returned.
fn try_load(d: &Dir, capacity: usize, shards: usize) -> (Cache, io::Result<Loaded>) {
    let mut c = Cache::for_tests(capacity, shards);
    let r = c.load(take(d));
    (c, r)
}

fn load(d: &Dir, capacity: usize, shards: usize) -> Cache {
    let (c, r) = try_load(d, capacity, shards);
    r.unwrap();
    c
}

/// The queue's keys, front first.
fn order(c: &Cache, queue: u8) -> Vec<Vec<u8>> {
    let q = c.shards[0].q.lock();
    let fifo = &q.fifo[queue as usize];
    fifo.iter().map(|e| e.key().to_vec()).collect()
}

#[test]
fn entries_of_every_size_come_back() {
    let _alone = TESTS.lock();
    let d = Dir::new("sizes");
    const N: usize = 5_000;
    // Another cache in the slab, which a save must leave alone.
    let other = Cache::for_tests(64 << 20, 2);
    let c = Cache::for_tests(256 << 20, 4);
    for i in 0..N {
        c.set(&key(i), &value(i)).unwrap();
        other.set(&key(i), b"other").unwrap();
    }
    for i in (0..N).step_by(7) {
        c.del(&key(i));
    }
    let held = c.get(&key(5)).unwrap();
    let n = c.len();
    let saved = c.save(&hold(&d)).unwrap();
    assert_eq!(saved.entries, n as u64);
    assert_eq!(std::fs::metadata(d.file()).unwrap().len(), saved.bytes);
    assert_eq!(held.value(), value(5));
    drop(held);
    for i in 0..N {
        assert_eq!(other.get(&key(i)).unwrap().value(), b"other");
        other.set(&key(i), &value(i % 900 + 21)).unwrap();
    }

    // Into another number of shards.
    let c = load(&d, 256 << 20, 8);
    assert_eq!(d.files(), 0);
    assert_eq!(c.len(), n);
    for i in 0..N {
        match c.get(&key(i)) {
            Some(e) => assert_eq!(e.value(), value(i), "{i}"),
            None => assert!(i.is_multiple_of(7), "{i}"),
        }
        assert_eq!(other.get(&key(i)).unwrap().value(), value(i % 900 + 21));
    }
    // It works like any cache: written, deleted from, evicting, resized.
    for i in 0..N {
        if i % 3 == 0 {
            assert_eq!(c.del(&key(i)), !i.is_multiple_of(7));
        } else {
            c.set(&key(i), b"new").unwrap();
        }
    }
    c.rebalance();
    for i in N..200_000 {
        c.set(&key(i), &[1; 3_000]).unwrap();
    }
    assert!(c.stats().evictions > 0);
    assert!(c.used_bytes() <= 256 << 20);
}

/// Entries larger than a shard's slice come back whatever the number of shards,
/// and count as they did.
#[test]
fn entries_larger_than_a_slice_come_back() {
    let _alone = TESTS.lock();
    let d = Dir::new("wide");
    let large = |i: usize| vec![i as u8; (5 + i) << 20];
    let c = Cache::for_tests(64 << 20, 1);
    for i in 0..4 {
        c.set(&key(i), &large(i)).unwrap();
    }
    for i in 4..1_000 {
        c.set(&key(i), &value(i)).unwrap();
    }
    let (n, mut from) = (c.len(), c);
    for shards in [16, 32, 2] {
        from.save(&hold(&d)).unwrap();
        let c = load(&d, 64 << 20, shards);
        assert_eq!(c.len(), n);
        for i in 0..4 {
            assert_eq!(c.get(&key(i)).unwrap().value(), &large(i)[..]);
        }
        assert!(c.common.wide() >= (26 << 20) / shards);
        let wide: usize = c.shards.iter().map(|s| s.check_charged().0).sum();
        assert_eq!(c.common.wide(), wide);
        // They leave like any other.
        for i in 0..4 {
            assert!(c.del(&key(i)));
        }
        assert_eq!(c.common.wide(), 0);
        for i in 0..4 {
            c.set(&key(i), &large(i)).unwrap();
        }
        from = c;
    }
    // Into a cache that has room for some of them, and then into one that the
    // larger ones do not fit at all.
    let there = |c: &Cache| -> Vec<usize> {
        (0..4)
            .filter(|&i| c.get(&key(i)).is_some_and(|e| *e.value() == large(i)[..]))
            .collect()
    };
    from.save(&hold(&d)).unwrap();
    let c = load(&d, 14 << 20, 16);
    let kept = there(&c);
    assert!((1..=2).contains(&kept.len()), "{kept:?}");
    assert!(c.used_bytes() <= 14 << 20, "{}", c.used_bytes());
    c.save(&hold(&d)).unwrap();
    let c = load(&d, 7 << 20, 16);
    let kept = there(&c);
    assert!(kept.len() <= 1 && kept.iter().all(|&i| i < 2), "{kept:?}");
    assert!(c.used_bytes() <= 7 << 20, "{}", c.used_bytes());
}

#[test]
fn deadlines_hold_and_the_expired_are_not_saved() {
    let _alone = TESTS.lock();
    let d = Dir::new("ttl");
    let c = Cache::for_tests(8 << 20, 2);
    for i in 0..1_000 {
        c.set_ex(&key(i), b"short", 1_000).unwrap();
        c.set_ex(&key(i + 1_000), b"long", Ttl::with_early(60_000, 500))
            .unwrap();
        c.set(&key(i + 2_000), b"ever").unwrap();
    }
    c.advance(2_000);
    assert_eq!(c.save(&hold(&d)).unwrap().entries, 2_000);

    let c = load(&d, 8 << 20, 2);
    assert_eq!(c.len(), 2_000);
    let left = c.ttl(&key(1_000)).unwrap().unwrap().get();
    assert!((50_000..=58_100).contains(&left), "{left}");
    let early = c.get(&key(1_000)).unwrap().early();
    assert_eq!(early, Ttl::with_early(1, 500).early_ms());
    assert_eq!(c.ttl(&key(2_000)), Some(None));
    assert_eq!(c.save(&hold(&d)).unwrap().entries, 2_000);

    // Expired while it was a file: loaded all the same, a miss, and
    // reclaimed by the crawler.
    let mut c = Cache::for_tests(8 << 20, 2);
    c.advance(100_000);
    let file = take(&d);
    let mut header = FileHeader::read(&file).unwrap();
    header.wall -= 200_000;
    file.write_all_at(&header.encode(), 0).unwrap();
    c.load(file).unwrap();
    assert_eq!(c.len(), 2_000);
    assert!(c.get(&key(1_000)).is_none());
    let mut crawler = c.crawler();
    while crawler.step(&c) {}
    assert_eq!((c.len(), c.stats().expired), (1_000, 1_000));
}

/// A bucket is as full after a restart as it would have been without one,
/// to the microsecond but for the time in between.
#[test]
fn rate_limits_go_on() {
    let _alone = TESTS.lock();
    let d = Dir::new("buckets");
    let c = Cache::for_tests(1 << 20, 2);
    let bucket = [crate::Bucket {
        key: b"b",
        capacity: 3,
        refill_us: 3_600_000_123,
    }];
    for left in [2, 1, 0] {
        assert_eq!(c.take_tokens(&bucket).unwrap().remaining(), [left]);
    }
    let before = c.take_tokens(&bucket).unwrap().retry_us;
    assert!(before > 3_590_000_000);
    c.save(&hold(&d)).unwrap();
    let c = load(&d, 1 << 20, 4);
    let after = c.take_tokens(&bucket).unwrap().retry_us;
    // The two clocks are read a moment apart, by the millisecond.
    assert!(
        (before - 60_000_000..=before + 2_000).contains(&after),
        "{before} {after}"
    );
}

#[test]
fn the_time_a_save_takes_counts_against_ttls() {
    let _alone = TESTS.lock();
    let d = Dir::new("slow");
    let c = Cache::for_tests(8 << 20, 1);
    c.set_ex(b"k", b"v", 60_000).unwrap();
    SAVE_TAKES.set(Duration::from_millis(500));
    c.save(&hold(&d)).unwrap();
    SAVE_TAKES.set(Duration::ZERO);
    let left = load(&d, 8 << 20, 1).ttl(b"k").unwrap().unwrap().get();
    // 100 ms of slack for the coarse clock's ticks.
    assert!(left <= 59_600, "{left}");
}

/// A wall clock an hour behind the one of the save: the hour is no longer to
/// live for an entry, nor to refuse for a rate limit.
#[test]
fn a_wall_clock_set_back_extends_nothing() {
    let _alone = TESTS.lock();
    let d = Dir::new("set-back");
    let c = Cache::for_tests(8 << 20, 1);
    c.set_ex(b"k", b"v", 60_000).unwrap();
    let bucket = [crate::Bucket {
        key: b"b",
        capacity: 1,
        refill_us: 60_000_000,
    }];
    assert!(c.take_tokens(&bucket).unwrap().allowed());
    c.save(&hold(&d)).unwrap();
    let whole = std::fs::read(d.file()).unwrap();
    let hour = Duration::from_secs(3_600);
    for ahead in [true, false] {
        std::fs::write(d.file(), &whole).unwrap();
        let file = take(&d);
        if ahead {
            // As a clock an hour ahead of this one would have left it.
            let mut header = FileHeader::read(&file).unwrap();
            header.wall += hour.as_millis() as i64;
            file.write_all_at(&header.encode(), 0).unwrap();
            let later = stamp(saved_at(&file).unwrap() + hour.as_millis() as i64);
            file.write_all_at(&later, FILE_HEADER as u64).unwrap();
        }
        let mut c = Cache::for_tests(8 << 20, 1);
        c.load(file).unwrap();
        // The two clocks are read a moment apart, by the millisecond.
        let left = c.ttl(b"k").unwrap().unwrap().get();
        assert!((50_000..=60_100).contains(&left), "{left}");
        let wait = c.take_tokens(&bucket).unwrap().retry_us;
        assert!((50_000_000..=60_100_000).contains(&wait), "{wait}");
    }
}

/// Such a directory takes the snapshot, but the names in it cannot be synced.
#[test]
fn a_directory_that_cannot_be_read_is_refused_at_once() {
    // SAFETY: only returns the user's id.
    if unsafe { libc::geteuid() } == 0 {
        return; // root reads everything
    }
    let d = Dir::new("unreadable");
    let mode = |m| std::fs::set_permissions(&d.0, PermissionsExt::from_mode(m)).unwrap();
    mode(0o300);
    let held = Snapshot::hold(&d.file()).map(|_| ());
    mode(0o700);
    assert_eq!(held.unwrap_err().kind(), ErrorKind::PermissionDenied);
}

#[test]
fn the_policy_comes_back() {
    let _alone = TESTS.lock();
    let d = Dir::new("policy");
    const N: usize = 6_400;
    let c = Cache::for_tests(4 << 20, 1);
    for i in 0..N {
        c.set(&key(i), &[0; 100]).unwrap();
    }
    {
        // Half of it moved to FREQUENT, in order.
        let mut q = c.shards[0].q.lock();
        for i in 0..N / 2 {
            let e = q.pop(RECENT).unwrap();
            e.flags().store(HALF, Relaxed);
            e.set_stage(if i.is_multiple_of(2) {
                ADMITTED_ONCE
            } else {
                0
            });
            q.promote(e);
        }
        q.target = q.capacity / 5;
    }
    let (used, len) = (c.used_bytes(), c.len());
    c.save(&hold(&d)).unwrap();

    let c = load(&d, 4 << 20, 1);
    assert_eq!((c.used_bytes(), c.len()), (used, len));
    for (queue, first) in [(FREQUENT, 0), (RECENT, N / 2)] {
        let got = order(&c, queue);
        assert_eq!(got.len(), N / 2);
        for (at, k) in got.iter().enumerate() {
            let i: usize = std::str::from_utf8(&k[4..]).unwrap().parse().unwrap();
            let off = at.abs_diff(i - first);
            assert!(off <= N / 2 / 64, "{i} at {at} of {queue}");
            let e = c.get(k).unwrap();
            let once = queue == FREQUENT && i.is_multiple_of(2);
            assert_eq!(e.stage(), if once { ADMITTED_ONCE } else { 0 });
        }
    }
    {
        let q = c.shards[0].q.lock();
        assert!(q.target.abs_diff(q.capacity / 5) <= q.capacity >> 15);
        for (i, e) in q.fifo.iter().flat_map(|f| f.iter().enumerate()) {
            assert_eq!(q.fifo[e.queue() as usize].find(e), Some(i));
        }
    }
    c.save(&hold(&d)).unwrap();

    // Into a smaller cache: the ones that were next to go are left out.
    let small = used / 2;
    let c = load(&d, small, 1);
    assert!(c.used_bytes() <= small && c.used_bytes() > small * 9 / 10);
    let kept = |r: std::ops::Range<usize>| r.filter(|&i| c.get(&key(i)).is_some()).count();
    let quarter = N / 4;
    assert_eq!(kept(0..quarter - 100), 0, "FREQUENT's front");
    assert_eq!(kept(2 * quarter..3 * quarter - 100), 0, "RECENT's front");
    assert!(kept(quarter..2 * quarter) > quarter * 9 / 10);
    assert!(kept(3 * quarter..N) > quarter * 9 / 10);
}

/// 200 bytes that LZ4 makes nothing of.
fn noise(i: usize) -> Vec<u8> {
    let mut x = i as u64 * 2 + 1;
    let words = std::iter::repeat_with(|| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x.wrapping_mul(0x2545_f491_4f6c_dd1d).to_le_bytes()
    });
    words.take(25).flatten().collect()
}

#[test]
fn a_damaged_file_loads_what_it_can() {
    damaged(false, |_| vec![7; 200]);
    damaged(true, noise);
}

/// A cache of these values, whose chunks are written `raw` or compressed.
fn damaged(raw: bool, value: impl Fn(usize) -> Vec<u8>) {
    let _alone = TESTS.lock();
    let d = Dir::new("damaged");
    let c = Cache::for_tests(64 << 20, 2);
    for i in 0..20_000 {
        c.set(&key(i), &value(i)).unwrap();
    }
    c.save(&hold(&d)).unwrap();
    let whole = std::fs::read(d.file()).unwrap();
    let in_memory = in_memory(&File::open(d.file()).unwrap());
    for (len, some) in [
        (8, false),
        (FILE_HEADER, false),
        (whole.len() - PAGE as usize, true),
    ] {
        std::fs::write(d.file(), &whole[..len]).unwrap();
        let (c, r) = try_load(&d, 64 << 20, 2);
        r.unwrap_err();
        assert_eq!(!c.is_empty(), some, "{len}");
        for i in 0..20_000 {
            assert!(c.get(&key(i)).is_none_or(|e| e.value() == value(i)));
        }
    }
    // Whatever is damaged, no wrong value is loaded, nor any of the chunk
    // it is in; the rest is.
    let load = |bytes: &[u8]| {
        std::fs::write(d.file(), bytes).unwrap();
        let (c, r) = try_load(&d, 64 << 20, 2);
        for i in 0..20_000 {
            assert!(c.get(&key(i)).is_none_or(|e| e.value() == value(i)));
        }
        (r, c.len())
    };
    let len = |at: usize| {
        let len = u64::from_le_bytes(whole[at + CRC..][..8].try_into().unwrap());
        assert_eq!(len & PACKED == 0, raw || in_memory);
        (len & !PACKED) as usize
    };
    let start = PAGE as usize;
    let first = start..start + HEAD + len(start);
    let records = first.start + HEAD;
    for at in [
        first.start,           // the CRC
        records + 1,           // a deadline
        records + 12,          // a value's length
        records + RECORD,      // a key
        records + RECORD + 50, // a value
        first.end - 1,
    ] {
        let mut bad = whole.clone();
        bad[at] ^= 0x10;
        let (r, len) = load(&bad);
        let l = r.unwrap();
        assert_eq!((l.damaged, l.left_out, l.entries), (1, 0, len), "{at}");
        assert!(len > 10_000 && len < 20_000, "{at}: {len}");
    }
    // Without the header nothing can be told; without a chunk's length,
    // nothing after it.
    for at in [9, 17, FILE_HEADER - 1, FILE_HEADER, first.start + CRC + 6] {
        let mut bad = whole.clone();
        bad[at] ^= 0x10;
        load(&bad).0.unwrap_err();
    }

    // Sound by its CRCs, but no save's: an impossible clock, and the same
    // chunk twice.
    let mut twice = whole[..first.end].to_vec();
    twice.resize(first.end.next_multiple_of(start), 0);
    twice.extend_from_slice(&whole[first]);
    let header = FileHeader {
        end: twice.len() as u64,
        wall: i64::MIN,
        cost: 0,
        target: u64::MAX,
        entries: u64::MAX,
    };
    twice[..FILE_HEADER].copy_from_slice(&header.encode());
    let (r, len) = load(&twice);
    assert!(r.unwrap().damaged >= 1);
    assert!(len > 0);
}

/// A header and two chunks that say the file goes on to where no page ends
/// any more. Only tmpfs has files long enough to hold the second.
#[cfg(target_os = "linux")]
#[test]
fn a_file_said_to_end_past_the_last_page() {
    let path = format!("/dev/shm/oxicache-endless-{}", std::process::id());
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&path)
        .unwrap();
    std::fs::remove_file(&path).unwrap();
    file.set_len(i64::MAX as u64).unwrap();
    let header = FileHeader {
        end: u64::MAX,
        wall: 0,
        cost: 0,
        target: 0,
        entries: 0,
    };
    file.write_all_at(&header.encode(), 0).unwrap();
    file.write_all_at(&stamp(0), FILE_HEADER as u64).unwrap();
    let second = (1 << 63) - PAGE;
    let first = second - PAGE - HEAD as u64;
    for (at, len) in [(PAGE, first), (second, i64::MAX as u64)] {
        let at = at + CRC as u64;
        file.write_all_at(&len.to_le_bytes(), at).unwrap();
    }
    let loaded = Cache::for_tests(1 << 20, 1).load(file).unwrap();
    assert_eq!((loaded.entries, loaded.damaged), (0, 2));
}

/// An entry with a chunk to itself is checked before it is stored too.
#[test]
fn a_damaged_long_value_is_left_out() {
    let _alone = TESTS.lock();
    let d = Dir::new("long");
    let c = Cache::for_tests(64 << 20, 1);
    c.set(b"long", &vec![7; 3 * CHUNK + 5]).unwrap();
    c.set(b"short", b"v").unwrap();
    c.save(&hold(&d)).unwrap();
    let whole = std::fs::read(d.file()).unwrap();
    let c = load(&d, 64 << 20, 1);
    assert!(c.get(b"long").unwrap().value() == vec![7; 3 * CHUNK + 5]);
    let value = whole.windows(64).position(|w| w == [7; 64]).unwrap();
    for at in [value - 1, value, value + 2 * CHUNK, value + 3 * CHUNK + 4] {
        let mut bad = whole.clone();
        bad[at] ^= 1;
        std::fs::write(d.file(), &bad).unwrap();
        let (c, l) = try_load(&d, 64 << 20, 1);
        let l = l.unwrap();
        assert_eq!((l.entries, l.left_out, l.damaged), (1, 0, 1), "{at}");
        assert!(c.get(b"long").is_none());
        assert_eq!(c.get(b"short").unwrap().value(), b"v");
    }
}

/// What is not a snapshot of ours is refused and left alone.
#[test]
fn only_a_snapshot_is_taken() {
    let d = Dir::new("other");
    let kept = d.0.join("kept");
    std::fs::write(&kept, b"my data").unwrap();
    let refused = |what: &str| {
        let ino = || std::fs::symlink_metadata(d.file()).unwrap().ino();
        let before = ino();
        assert!(hold(&d).take().is_err(), "{what}");
        assert_eq!(before, ino(), "{what}");
    };
    for text in [&b""[..], b"short", &[b'x'; 5_000]] {
        std::fs::write(d.file(), text).unwrap();
        refused("a file");
        assert_eq!(std::fs::read(d.file()).unwrap(), text);
    }
    std::fs::remove_file(d.file()).unwrap();
    std::os::unix::fs::symlink(&kept, d.file()).unwrap();
    refused("a link");
    assert_eq!(std::fs::read(&kept).unwrap(), b"my data");
    std::fs::remove_file(d.file()).unwrap();
    std::fs::create_dir(d.file()).unwrap();
    refused("a directory");
}

#[test]
fn one_holder_at_a_time() {
    let d = Dir::new("held");
    let first = hold(&d);
    std::fs::write(first.partial(), b"being saved").unwrap();
    assert!(Snapshot::hold(&d.file()).unwrap().is_none());
    assert_eq!(std::fs::read(first.partial()).unwrap(), b"being saved");
    drop(first);
    hold(&d);
}

/// A cache a little smaller loses what does not fit, not the first entry of
/// every queue, which may be all there is.
#[test]
fn a_smaller_cache_keeps_what_fits() {
    let _alone = TESTS.lock();
    let d = Dir::new("smaller");
    let c = Cache::for_tests(64 << 20, 1);
    let value = vec![1; 21 << 20];
    for key in [b"a", b"b", b"c"] {
        c.set(key, &value).unwrap();
    }
    {
        // Two in one queue and one in the other.
        let mut q = c.shards[0].q.lock();
        let e = q.pop(RECENT).unwrap();
        q.promote(e);
    }
    c.save(&hold(&d)).unwrap();
    let (c, loaded) = try_load(&d, 60 << 20, 1);
    let loaded = loaded.unwrap();
    assert_eq!((loaded.entries, loaded.left_out), (2, 1));
    let q = c.shards[0].q.lock();
    assert!(q.used() <= q.capacity);
}

/// Shards that are given more than they hold, as keys fall into others
/// than they were saved from, keep the entries furthest from eviction.
#[test]
fn an_overfull_shard_leaves_out_its_coldest() {
    let _alone = TESTS.lock();
    let d = Dir::new("skew");
    let c = Cache::for_tests(16 << 20, 1);
    const N: usize = 540;
    for i in 0..N {
        c.set(&key(i), &[1; 30_000]).unwrap();
    }
    assert_eq!(c.len(), N, "just fits");
    c.save(&hold(&d)).unwrap();
    let (c, loaded) = try_load(&d, 16 << 20, 16);
    let loaded = loaded.unwrap();
    assert_eq!(loaded.entries, c.len());
    assert_eq!(loaded.entries + loaded.left_out, N);
    assert!(loaded.left_out > 0, "never spread evenly");
    for s in &c.shards {
        let q = s.q.lock();
        assert!(q.used() <= q.capacity);
    }
    // In each shard what is missing is colder than what it kept, to within
    // a bucket.
    let mut coldest = [usize::MAX; 16];
    let shard = |i: usize| {
        let at = std::ptr::from_ref(c.locate(&key(i)).0);
        c.shards.iter().position(|s| std::ptr::eq(s, at)).unwrap()
    };
    let (kept, lost): (Vec<_>, Vec<_>) = (0..N).partition(|&i| c.get(&key(i)).is_some());
    for i in kept {
        coldest[shard(i)] = coldest[shard(i)].min(i);
    }
    for i in lost {
        assert!(i <= coldest[shard(i)].saturating_add(N / 64 + 1), "{i}");
    }
}

#[test]
fn a_failed_save_leaves_nothing() {
    let _alone = TESTS.lock();
    let d = Dir::new("failed");
    let fill = || {
        let c = Cache::for_tests(16 << 20, 2);
        for i in 0..10_000 {
            c.set(&key(i), &[7; 200]).unwrap();
        }
        c
    };
    let full = OpenOptions::new().write(true).open("/dev/full").unwrap();
    let e = fill().save_to(&full).unwrap_err();
    assert_eq!(e.kind(), ErrorKind::StorageFull);
    // It cannot replace a directory: the partial file goes.
    std::fs::create_dir(d.file()).unwrap();
    fill().save(&hold(&d)).unwrap_err();
    assert_eq!(d.files(), 1);
}

/// An empty cache is saved and loaded, and what a killed save left is
/// cleared away.
#[test]
fn nothing_to_save() {
    let _alone = TESTS.lock();
    let d = Dir::new("empty");
    std::fs::write(beside(&d.file(), ".tmp"), b"half").unwrap();
    assert!(hold(&d).take().unwrap().is_none());
    assert_eq!(d.files(), 0);
    let c = Cache::for_tests(1 << 20, 2);
    assert_eq!(c.save(&hold(&d)).unwrap().entries, 0);
    assert!(load(&d, 1 << 20, 2).is_empty());
}

/// A counter is written as the value it has, whichever way its record goes,
/// and counted on from after.
#[test]
fn counters_are_saved_as_their_values() {
    let _alone = TESTS.lock();
    let d = Dir::new("counters");
    let c = Cache::for_tests(16 << 20, 1);
    let long = vec![b'k'; CHUNK + 3];
    let counters = [
        (&b"a"[..], 1),
        (b"bb", 300),
        (&long, 70_000),
        (b"ccc", -5_000_000_000),
    ];
    for (i, (key, n)) in counters.into_iter().enumerate() {
        c.incr(key, n, 3_600_000).unwrap();
        c.incr(key, n, 0).unwrap();
        // What follows a counter is read from where its value ends.
        c.set(&[i as u8], &value(i)).unwrap();
    }
    c.save(&hold(&d)).unwrap();
    let c = load(&d, 16 << 20, 1);
    assert_eq!(c.len(), 2 * counters.len());
    assert_eq!(c.get(b"bb").unwrap().value(), [0xcd, 2, 88]);
    for (i, (key, n)) in counters.into_iter().enumerate() {
        assert_eq!(c.get(&[i as u8]).unwrap().value(), value(i));
        assert_eq!(c.incr(key, n, 0), Ok(3 * n));
        assert!(c.ttl(key).unwrap().is_some());
    }
}
