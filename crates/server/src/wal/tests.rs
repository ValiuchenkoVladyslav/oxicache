use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use super::format::{BLOCK, DATA_OFFSET, HEADER};
use super::*;
use crate::cache::Cache;

/// A log file in a fresh temporary directory, removed on drop.
struct TempLog(PathBuf);

impl TempLog {
    fn new() -> Self {
        static N: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "oxicache-wal-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir.join("log"))
    }

    fn config(&self, size: u64) -> Config {
        Config::new(&self.0, size)
    }
}

impl Drop for TempLog {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(self.0.parent().unwrap());
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Op {
    Set(Vec<u8>, Vec<u8>),
    Del(Vec<u8>),
}

fn own(r: Record<'_>) -> Op {
    match r {
        Record::Set(k, v) => Op::Set(k.to_vec(), v.to_vec()),
        Record::Del(k) => Op::Del(k.to_vec()),
    }
}

/// Open the raw log and collect what it replays.
fn open(cfg: &Config, reserve: u64) -> (Wal, Vec<Op>) {
    let mut ops = Vec::new();
    let (wal, rec) = Wal::open(cfg, reserve, 1, |r| ops.push(own(r))).unwrap();
    assert_eq!(rec.records, ops.len() as u64);
    (wal, ops)
}

fn log(wal: &Wal, r: Record<'_>) {
    wal.reserve(r.size());
    wal.append(0, r);
}

const RESERVE: u64 = 16 << 10;
const SIZE: u64 = DATA_OFFSET + 5 * RESERVE + 2 * BLOCK as u64;

#[test]
fn creates_replays_and_appends() {
    let t = TempLog::new();
    let cfg = t.config(SIZE);
    let (wal, ops) = open(&cfg, RESERVE);
    assert!(ops.is_empty());
    assert_eq!(std::fs::metadata(&t.0).unwrap().len(), SIZE);
    log(&wal, Record::Set(b"a", b"1"));
    log(&wal, Record::Del(b"b"));
    drop(wal);

    let (wal, ops) = open(&cfg, RESERVE);
    assert_eq!(
        ops,
        [Op::Set(b"a".into(), b"1".into()), Op::Del(b"b".into())]
    );
    // The next run appends after what it replayed, rewriting the partial
    // block without disturbing it.
    log(&wal, Record::Set(b"c", &[7; 5000]));
    drop(wal);
    let (_, ops) = open(&cfg, RESERVE);
    assert_eq!(ops.len(), 3);
    assert_eq!(ops[2], Op::Set(b"c".into(), vec![7; 5000]));
}

#[test]
fn appends_are_durable_once_waited_for() {
    let t = TempLog::new();
    let (wal, _) = open(&t.config(SIZE), RESERVE);
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    for i in 0..50u32 {
        log(&wal, Record::Set(&i.to_le_bytes(), b"v"));
        let lsn = take_last();
        assert!(lsn > 0);
        rt.block_on(wal.wait_durable(lsn));
        assert!(wal.durable_lsn() >= lsn);
    }
    assert_eq!(take_last(), 0);
    assert!(wal.stats().commits.load(Ordering::Relaxed) >= 1);
}

#[test]
fn a_torn_record_ends_the_log() {
    let t = TempLog::new();
    let cfg = t.config(SIZE);
    let (wal, _) = open(&cfg, RESERVE);
    log(&wal, Record::Set(b"a", b"1"));
    log(&wal, Record::Set(b"b", b"2"));
    drop(wal);
    // Flip the last byte of the second record, as a torn write would.
    let at = DATA_OFFSET + 2 * Record::Set(b"a", b"1").size() - 1;
    let f = OpenOptions::new().write(true).open(&t.0).unwrap();
    std::os::unix::fs::FileExt::write_all_at(&f, b"X", at).unwrap();
    drop(f);

    let (wal, ops) = open(&cfg, RESERVE);
    assert_eq!(ops, [Op::Set(b"a".into(), b"1".into())]);
    log(&wal, Record::Set(b"c", b"3"));
    drop(wal);
    let (_, ops) = open(&cfg, RESERVE);
    assert_eq!(
        ops,
        [
            Op::Set(b"a".into(), b"1".into()),
            Op::Set(b"c".into(), b"3".into())
        ]
    );
}

fn forge(t: &TempLog, lsn: u64, epoch: u32, r: Record<'_>, corrupt: bool) {
    let mut buf = Vec::new();
    r.encode(lsn, epoch, &mut buf);
    if corrupt {
        *buf.last_mut().unwrap() ^= 1;
    }
    let f = OpenOptions::new().write(true).open(&t.0).unwrap();
    std::os::unix::fs::FileExt::write_all_at(&f, &buf, DATA_OFFSET + lsn).unwrap();
}

/// A record a crashed run wrote but never acknowledged, left beyond the end
/// of the log, is not replayed once a later run has written up to it, even
/// though its LSN and CRC are right.
#[test]
fn a_crashed_runs_leftovers_are_not_replayed() {
    let t = TempLog::new();
    let cfg = t.config(SIZE);
    let (wal, _) = open(&cfg, RESERVE); // epoch 1
    log(&wal, Record::Set(b"a", b"1"));
    drop(wal);
    // What epoch 1 might have left: a complete record two blocks on, behind
    // a block it never wrote. Recovery stops at that block.
    let b = 2 * BLOCK as u64;
    forge(&t, b, 1, Record::Set(b"y", b"stale"), false);

    let (wal, ops) = open(&cfg, RESERVE); // epoch 2
    assert_eq!(ops, [Op::Set(b"a".into(), b"1".into())]);
    // Epoch 2 writes exactly up to the stale record.
    let a = Record::Set(b"a", b"1").size();
    let fill = vec![9; (b - a) as usize - Record::Set(b"z", b"").size() as usize];
    log(&wal, Record::Set(b"z", &fill));
    drop(wal);
    let (_, ops) = open(&cfg, RESERVE);
    assert_eq!(
        ops,
        [
            Op::Set(b"a".into(), b"1".into()),
            Op::Set(b"z".into(), fill)
        ]
    );
}

/// Mid-block, an invalid record is the zero padding that ends an
/// overlapping commit (or an unacknowledged torn one), and the log goes on
/// at the next block; at a block boundary it is the end.
#[test]
fn replay_skips_to_the_next_block_only_from_mid_block() {
    let t = TempLog::new();
    let cfg = t.config(SIZE);
    drop(open(&cfg, RESERVE).0); // epoch 1
    let a = Record::Set(b"a", b"1");
    forge(&t, 0, 1, a, false);
    // Torn, then zeros to the block's end.
    forge(&t, a.size(), 1, Record::Set(b"t", b"torn"), true);
    let blk = BLOCK as u64;
    forge(&t, blk, 1, Record::Del(b"b"), false);
    // An unwritten block, then a record: not reached.
    forge(&t, 3 * blk, 1, Record::Del(b"c"), false);

    let (wal, ops) = open(&cfg, RESERVE); // epoch 2
    assert_eq!(
        ops,
        [Op::Set(b"a".into(), b"1".into()), Op::Del(b"b".into())]
    );
    // The next run carries on after the last record it replayed.
    log(&wal, Record::Del(b"d"));
    drop(wal);
    let (_, ops) = open(&cfg, RESERVE);
    assert_eq!(ops.len(), 3);
    assert_eq!(ops[2], Op::Del(b"d".into()));
}

#[test]
fn only_one_process_may_open_a_log() {
    let t = TempLog::new();
    let cfg = t.config(SIZE);
    let (wal, _) = open(&cfg, RESERVE);
    let err = Wal::open(&cfg, RESERVE, 1, |_| {}).err().unwrap();
    assert!(err.to_string().contains("in use"), "{err}");
    drop(wal);
    open(&cfg, RESERVE);
}

#[test]
fn refuses_a_log_too_small_for_the_capacity_or_not_a_log() {
    let t = TempLog::new();
    let err = Wal::open(&t.config(SIZE), SIZE, 1, |_| {}).err().unwrap();
    assert!(err.to_string().contains("four times"), "{err}");
    std::fs::write(&t.0, vec![1; 3 * BLOCK]).unwrap();
    let err = Wal::open(&t.config(SIZE), RESERVE, 1, |_| {})
        .err()
        .unwrap();
    assert!(err.to_string().contains("superblock"), "{err}");
}

fn cache(t: &TempLog, capacity: usize, size: u64) -> Arc<Cache> {
    cache_with(t, capacity, size, 1)
}

fn cache_with(t: &TempLog, capacity: usize, size: u64, min_window: usize) -> Arc<Cache> {
    let mut cfg = t.config(size);
    cfg.min_window = min_window;
    cfg.pool = POOL.with(|p| p.get());
    Cache::with_wal(
        NonZeroUsize::new(capacity).unwrap(),
        NonZeroUsize::new(2).unwrap(),
        &cfg,
    )
    .unwrap()
    .0
}

/// Drop the cache and wait for its log to close: the checkpoint thread may
/// briefly hold the last handle.
fn close(c: Arc<Cache>) {
    let mut c = c;
    loop {
        match Arc::try_unwrap(c) {
            Ok(c) => return drop(c),
            Err(back) => {
                c = back;
                std::thread::yield_now();
            }
        }
    }
}

/// Write many times more than the log holds, through the cache: the log
/// wraps the ring many times, checkpoints keep freeing space, and a restart
/// still finds every key at its last value.
#[test]
fn checkpoints_keep_a_wrapping_log_replayable() {
    let t = TempLog::new();
    let capacity = 64 << 10;
    let size = DATA_OFFSET + 4 * capacity as u64 + 2 * BLOCK as u64;
    let c = cache(&t, capacity, size);
    let mut last: HashMap<Vec<u8>, Option<Vec<u8>>> = HashMap::new();
    for i in 0..20_000u32 {
        let k = format!("k{}", i % 700).into_bytes();
        if i % 7 == 0 {
            c.del(&k);
            last.insert(k, None);
        } else {
            let v = vec![(i % 251) as u8; (i % 300) as usize];
            c.set(&k, &v).unwrap();
            last.insert(k, Some(v));
        }
    }
    let wal = c.wal().unwrap();
    assert!(wal.stats().bytes.load(Ordering::Relaxed) > 4 * size);
    assert!(wal.stats().checkpoints.load(Ordering::Relaxed) > 0);
    assert!(wal.used_bytes() <= size);
    let resident: Vec<(Vec<u8>, Vec<u8>)> = last
        .keys()
        .filter_map(|k| c.get(k).map(|e| (k.clone(), e.value().to_vec())))
        .collect();
    assert!(!resident.is_empty());
    close(c);

    let c = cache(&t, capacity, size);
    let mut found = 0;
    for (k, v) in &last {
        if let Some(e) = c.get(k) {
            found += 1;
            assert_eq!(Some(e.value()), v.as_deref(), "key {k:?}");
        }
    }
    assert!(found >= resident.len() / 2, "{found} of {}", resident.len());
    // Replay is not counted as traffic.
    assert_eq!(c.stats().del_misses + c.stats().del_hits, 0);
}

/// Keys written once, then left alone while overwrites of other keys wrap
/// the log many times over, survive a restart only through checkpoints
/// re-logging them.
#[test]
fn checkpoints_carry_untouched_entries_forward() {
    let t = TempLog::new();
    let capacity = 64 << 10;
    let size = DATA_OFFSET + 4 * capacity as u64 + 2 * BLOCK as u64;
    let c = cache(&t, capacity, size);
    for i in 0..100u32 {
        c.set(format!("keep{i}").as_bytes(), &i.to_le_bytes())
            .unwrap();
    }
    for i in 0..20_000u32 {
        c.set(format!("churn{}", i % 4).as_bytes(), &[1; 100])
            .unwrap();
    }
    assert!(c.wal().unwrap().stats().checkpoints.load(Ordering::Relaxed) >= 3);
    close(c);
    let c = cache(&t, capacity, size);
    for i in 0..100u32 {
        let e = c
            .get(format!("keep{i}").as_bytes())
            .expect("kept entry lost");
        assert_eq!(e.value(), i.to_le_bytes());
    }
}

/// Writers that fill the log wait for the checkpoint thread instead of
/// overrunning records that are still needed, also with many at once.
#[test]
fn concurrent_writers_never_overrun_the_log() {
    let t = TempLog::new();
    let capacity = 64 << 10;
    let size = DATA_OFFSET + 4 * capacity as u64 + 2 * BLOCK as u64;
    let c = cache(&t, capacity, size);
    std::thread::scope(|s| {
        for w in 0..4u8 {
            let c = &c;
            s.spawn(move || {
                for i in 0..5_000u32 {
                    let k = format!("w{w}-{}", i % 100);
                    c.set(k.as_bytes(), &[w; 200]).unwrap();
                }
            });
        }
    });
    assert!(c.wal().unwrap().stats().checkpoints.load(Ordering::Relaxed) > 0);
    close(c);
    let c = cache(&t, capacity, size);
    assert!(!c.is_empty());
    for w in 0..4u8 {
        for i in 0..100 {
            if let Some(e) = c.get(format!("w{w}-{i}").as_bytes()) {
                assert_eq!(e.value(), &[w; 200]);
            }
        }
    }
}

/// Many writers with several commits forced in flight at once: commits end
/// on block boundaries (padding), finish in any order, and the log still
/// replays every key at its last value, across wraps and checkpoints.
#[test]
fn overlapping_commits_replay_like_serial_ones() {
    overlapping_commits(false);
}

#[test]
fn overlapping_commits_replay_like_serial_ones_on_the_thread_pool() {
    overlapping_commits(true);
}

thread_local! {
    static POOL: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn overlapping_commits(pool: bool) {
    POOL.with(|p| p.set(pool));
    let t = TempLog::new();
    let capacity = 256 << 10;
    let size = DATA_OFFSET + 5 * capacity as u64;
    let c = cache_with(&t, capacity, size, 8);
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let last: Vec<Vec<(String, Vec<u8>)>> = std::thread::scope(|s| {
        let hs: Vec<_> = (0..8u8)
            .map(|w| {
                let (c, rt) = (&c, &rt);
                s.spawn(move || {
                    let mut mine = HashMap::new();
                    for i in 0..3_000u32 {
                        let k = format!("w{w}-{}", i % 50);
                        let v = vec![w; (i % 97) as usize];
                        c.set(k.as_bytes(), &v).unwrap();
                        // Wait for durability like a connection does, so
                        // commits stay small and many.
                        if i % 4 == 0 {
                            let lsn = take_last();
                            rt.block_on(c.wal().unwrap().wait_durable(lsn));
                        }
                        mine.insert(k, v);
                    }
                    mine.into_iter().collect()
                })
            })
            .collect();
        hs.into_iter().map(|h| h.join().unwrap()).collect()
    });
    let st = c.wal().unwrap().stats();
    assert!(
        st.padding.load(Ordering::Relaxed) > 0,
        "no commit overlapped"
    );
    assert!(st.window.load(Ordering::Relaxed) >= 8);
    close(c);

    let c = cache(&t, capacity, size);
    let mut found = 0;
    for (k, v) in last.iter().flatten() {
        if let Some(e) = c.get(k.as_bytes()) {
            assert_eq!(e.value(), v, "key {k}");
            found += 1;
        }
    }
    assert!(found > 300, "{found}");
}

#[test]
fn header_size_stays_below_entry_overhead() {
    // A checkpoint re-logs at most the cache's capacity only because a
    // record never takes more log space than its entry takes cache budget,
    // whose header alone is 32 bytes.
    const { assert!(HEADER + 4 <= 32) };
}
