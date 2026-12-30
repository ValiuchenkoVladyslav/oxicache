//! Saving to and loading from tmpfs, where the file is memory too, must not
//! take the process and the file together past the cache's capacity: a server
//! would be killed for it. Alone in its binary, as it
//! reads the process's resident memory.
#![cfg(target_os = "linux")]

use std::fs::File;
use std::num::NonZeroUsize;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};

use oxicache_core::{Cache, Snapshot};

const MIB: usize = 1 << 20;
const CAPACITY: usize = 192 * MIB;
/// What a save or a load may take over the capacity, for what its threads
/// have in hand. It must not grow with the capacity.
const OVER: usize = 8 * MIB;

fn resident() -> usize {
    let s = std::fs::read_to_string("/proc/self/status").unwrap();
    let line = s.lines().find(|l| l.starts_with("RssAnon:")).unwrap();
    let kb: usize = line.split_whitespace().nth(1).unwrap().parse().unwrap();
    kb << 10
}

/// The most that `taken` returned while `f` ran. It adds up what is read one
/// after the other while memory moves between them, so it has to read where
/// memory goes to before where it comes from: the other way round, some
/// would be counted twice.
fn peak(taken: impl Fn() -> usize + Sync, f: impl FnOnce()) -> usize {
    let done = AtomicBool::new(false);
    std::thread::scope(|s| {
        let watch = s.spawn(|| {
            let mut most = 0;
            while !done.load(Relaxed) {
                most = most.max(taken());
                std::thread::sleep(std::time::Duration::from_micros(500));
            }
            most
        });
        f();
        done.store(true, Relaxed);
        watch.join().unwrap()
    })
}

#[test]
fn memory_stays_flat() {
    let dir = format!("/dev/shm/oxicache-memory-{}", std::process::id());
    let dir = Path::new(&dir);
    let _ = std::fs::remove_dir_all(dir);
    std::fs::create_dir(dir).unwrap();
    let path = dir.join("snapshot");
    let n = |n| NonZeroUsize::new(n).unwrap();
    // Values that LZ4 cannot shrink: the file takes the most it can.
    let mut x = 1u64;
    let noise = std::iter::repeat_with(|| {
        x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        (x >> 56) as u8
    });
    let noise: Vec<u8> = noise.take(21 * MIB).collect();
    // What is not the cache's.
    let base = resident();
    // The shortest have the largest index, next to their size.
    for len in [9, 100, 3_000, 150_000, 5 * MIB] {
        let c = Cache::new(n(CAPACITY), n(4));
        for i in 0..CAPACITY / (len + 60) {
            let at = i * len % (16 * MIB);
            c.set(&i.to_be_bytes(), &noise[at..at + len]).unwrap();
        }
        let snapshot = Snapshot::hold(&path).unwrap().unwrap();
        let bytes =
            |m: std::io::Result<std::fs::Metadata>| m.map_or(0, |m| m.blocks() as usize * 512);
        let before = resident();
        // Sizes that fit their chunks badly take a little more than they
        // are charged. A server lowers its budget by it, a test does not.
        let full = (base + CAPACITY).max(before);
        let limit = full + OVER;
        let expected = base + CAPACITY / 2..base + CAPACITY + OVER;
        assert!(expected.contains(&before), "{len}: {before}");
        let tmp = dir.join("snapshot.tmp");
        let taken = || {
            let whole = bytes(std::fs::metadata(&path));
            whole + bytes(std::fs::metadata(&tmp)) + resident()
        };
        let most = peak(taken, || {
            c.save(&snapshot, b"").unwrap();
        });
        assert!(most < limit, "saving {len}: {most} > {limit}");

        let file: File = snapshot.take().unwrap().unwrap();
        let same = file.try_clone().unwrap();
        let mut c = Cache::new(n(CAPACITY), n(4));
        let most = peak(
            || resident() + bytes(same.metadata()),
            || {
                c.load(file).unwrap();
            },
        );
        assert!(most < limit, "loading {len}: {most} > {limit}");
        let after = resident();
        assert!(after < full + OVER / 2, "loaded {len}: {after}");
        assert!(!c.is_empty());
        // Gives its memory back, so that the next starts from none.
        c.save(&snapshot, b"").unwrap();
        std::fs::remove_file(&path).unwrap();
    }
    std::fs::remove_dir_all(dir).unwrap();
}
