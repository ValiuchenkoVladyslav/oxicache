//! What the log's thread keeps once there is nothing left to read. Alone in its
//! process, as the slab and the large entries are the process's.

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, Instant};

use oxicache_core::{Cache, large_bytes, slab_usage};
use oxicache_server::log::{Broker, Following, RETENTION, Settings, Starting, memory};

const SMALL: u32 = 4000;

fn server(broker: &memory::Broker, name: &str) -> (Arc<Cache>, Following) {
    let n = |n| NonZeroUsize::new(n).unwrap();
    let cache = Arc::new(Cache::with_seed(n(64 << 20), n(1), 7));
    let settings = Settings {
        broker: Broker::Memory(broker.clone()),
        prefix: "t".into(),
        replicas: 1,
        queue: 1 << 20,
        retention: RETENTION,
    };
    let starting = Starting::new(settings, |k| cache.hash(k), name, "z").unwrap();
    starting.check(None).unwrap();
    let following = starting.follow(&cache, None).unwrap();
    (cache, following)
}

/// The entries it removed last were freed with the next ones it did, or never: a
/// value of many megabytes, and the spans the small ones were in.
#[test]
fn what_the_log_removed_last_is_freed() {
    let broker = memory::Broker::new();
    let (_a, writer) = server(&broker, "a");
    let (cache, _following) = server(&broker, "b");
    let large = b"large".to_vec();
    cache.set(&large, &vec![7; 8 << 20]).unwrap();
    let small = (0..SMALL).map(|i| i.to_le_bytes().to_vec());
    let keys: Vec<_> = small.chain([large]).collect();
    for key in &keys[..SMALL as usize] {
        cache.set(key, &[7; 300]).unwrap();
    }
    // This thread's own must not be what is seen.
    oxicache_core::flush_thread_cache();
    assert!(large_bytes() >= 8 << 20);
    for key in &keys {
        writer.log().changed(cache.hash(key));
    }
    let start = Instant::now();
    let late = |since: Instant| since.elapsed() > Duration::from_secs(10);
    while !cache.is_empty() {
        assert!(!late(start), "{} not removed", cache.len());
        std::thread::sleep(Duration::from_millis(1));
    }
    let start = Instant::now();
    loop {
        let slab = slab_usage();
        let kept = [large_bytes(), slab.mapped - slab.pool - slab.free];
        if kept == [0, 0] {
            break;
        }
        assert!(!late(start), "{kept:?} bytes kept, large and small");
        std::thread::sleep(Duration::from_millis(50));
    }
}
