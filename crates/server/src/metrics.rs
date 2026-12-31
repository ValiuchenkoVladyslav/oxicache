//! Operational counters and their Prometheus text rendering. One
//! [`Metrics`] is shared by every listener bound from one
//! [`Options`](crate::tcp::Options) (a clone shares it, like the connection
//! budget), and the HTTP front end serves it at `GET /metrics`.

use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Instant;

use crate::hot::HotKeys;
use crate::log::Log;
use crate::tcp::ConnLimit;
use oxicache_core::Cache;

/// Counters owned by the front ends: what was refused, not what the cache
/// holds. Cache-level numbers (hits, misses, evictions, bytes, items) live
/// with the cache's shards and are summed when rendered.
pub struct Metrics {
    /// Requests refused for a wrong or missing token: one per TCP
    /// connection, one per HTTP request.
    pub auth_failures: AtomicU64,
    /// SET requests refused because the entry exceeds the per-shard capacity.
    pub set_too_large: AtomicU64,
    /// Whether the cache can be kept in its snapshot. Not set if it is not to be.
    pub snapshot: OnceLock<bool>,
    /// The keys asked for most, sampled; served at `GET /hotkeys`.
    pub hot: HotKeys,
    start: Instant,
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

impl Metrics {
    pub fn new() -> Self {
        Self {
            auth_failures: AtomicU64::new(0),
            set_too_large: AtomicU64::new(0),
            snapshot: OnceLock::new(),
            hot: HotKeys::default(),
            start: Instant::now(),
        }
    }

    /// Every metric, in the Prometheus text exposition format.
    pub fn render(&self, cache: &Cache, limit: &ConnLimit, log: Option<&Log>) -> String {
        use std::fmt::Write;
        let s = cache.stats();
        let mut out = String::with_capacity(2 << 10);
        let mut labelled = |name: &str, help: &str, values: &[(&str, u64)]| {
            // As Prometheus names them: `_total` for counters, and only those.
            let kind = if name.ends_with("_total") {
                "counter"
            } else {
                "gauge"
            };
            let _ = write!(out, "# HELP {name} {help}\n# TYPE {name} {kind}\n");
            for (labels, value) in values {
                let _ = match *labels {
                    "" => writeln!(out, "{name} {value}"),
                    labels => writeln!(out, "{name}{{{labels}}} {value}"),
                };
            }
        };
        if let Some(log) = log {
            log.metrics(&mut labelled);
        }
        let mut metric = |name: &str, help: &str, value: u64| labelled(name, help, &[("", value)]);
        if let Some(&up) = self.snapshot.get() {
            metric(
                "oxicache_snapshot_up",
                "Whether the snapshot is in use, or the server runs without it",
                u64::from(up),
            );
        }
        metric(
            "oxicache_get_hits_total",
            "GET requests answered with a value",
            s.get_hits,
        );
        metric(
            "oxicache_get_misses_total",
            "GET requests answered not found",
            s.get_misses,
        );
        metric(
            "oxicache_del_hits_total",
            "DEL and GETDEL requests that removed an entry",
            s.del_hits,
        );
        metric(
            "oxicache_del_misses_total",
            "DEL and GETDEL requests answered not found",
            s.del_misses,
        );
        metric(
            "oxicache_evictions_total",
            "Live entries evicted to make room for new ones",
            s.evictions,
        );
        metric(
            "oxicache_expired_total",
            "Entries reclaimed because their TTL ran out",
            s.expired,
        );
        metric(
            "oxicache_set_too_large_total",
            "SET requests refused because the entry exceeds the per-shard capacity",
            self.set_too_large.load(Relaxed),
        );
        metric(
            "oxicache_auth_failures_total",
            "Requests refused for a wrong or missing token",
            self.auth_failures.load(Relaxed),
        );
        metric(
            "oxicache_used_bytes",
            "Bytes held by cached entries, bookkeeping included",
            s.used_bytes as u64,
        );
        metric(
            "oxicache_capacity_bytes",
            "Configured memory budget for cached entries",
            s.capacity as u64,
        );
        metric("oxicache_items", "Entries currently cached", s.items as u64);
        let slab = oxicache_core::slab_usage();
        metric(
            "oxicache_slab_mapped_bytes",
            "Bytes of slab memory that are resident: chunks and the pool",
            slab.mapped as u64,
        );
        metric(
            "oxicache_slab_pool_bytes",
            "Bytes of resident slab memory free for chunks of any size class",
            slab.pool as u64,
        );
        metric(
            "oxicache_slab_free_bytes",
            "Bytes of free slab chunks that only their own size class can take",
            slab.free as u64,
        );
        metric(
            "oxicache_slab_evacuating_spans",
            "Slab spans whose entries are being moved out so their memory can be reused",
            slab.evacuating as u64,
        );
        metric(
            "oxicache_slab_moved_bytes_total",
            "Bytes of slab chunks that entries were moved into",
            slab.moved as u64,
        );
        metric(
            "oxicache_large_bytes",
            "Bytes of the pages held by entries too large for the slab",
            oxicache_core::large_bytes() as u64,
        );
        metric(
            "oxicache_open_connections",
            "Connections currently open, TCP and HTTP together",
            limit.open() as u64,
        );
        metric(
            "oxicache_max_connections",
            "Configured cap on open connections",
            limit.max().get() as u64,
        );
        metric(
            "oxicache_accept_waits_total",
            "Accepts that had to wait for a free connection slot",
            limit.waits(),
        );
        metric(
            "oxicache_uptime_seconds",
            "Seconds since the server started",
            self.start.elapsed().as_secs(),
        );
        let _ = write!(
            out,
            "# HELP oxicache_build_info Server version, as a label\n\
             # TYPE oxicache_build_info gauge\n\
             oxicache_build_info{{version=\"{}\"}} 1\n",
            env!("CARGO_PKG_VERSION")
        );
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// As Prometheus reads it: help and type once for each name, before its values.
    #[test]
    fn the_log_is_reported_if_there_is_one() {
        let cache = Cache::for_tests(1 << 20, 1);
        let limit = ConnLimit::new(std::num::NonZeroUsize::MIN);
        let log = Log::for_tests(true);
        log.changed(b"k");
        let metrics = Metrics::new();
        let all = metrics.render(&cache, &limit, Some(&log));
        for lines in [
            "# HELP oxicache_log_queued Keys not written to the log yet\n\
             # TYPE oxicache_log_queued gauge\n\
             oxicache_log_queued 1\n",
            "# TYPE oxicache_log_behind_seconds gauge\n\
             oxicache_log_behind_seconds{log=\"general\"} 0\n\
             oxicache_log_behind_seconds{log=\"zone\"} 0\n",
            "# TYPE oxicache_log_read_total counter\n",
        ] {
            assert!(all.contains(lines), "{lines}\n{all}");
        }
        assert!(!metrics.render(&cache, &limit, None).contains("_log_"));
    }

    #[test]
    fn the_snapshot_is_reported_if_there_is_to_be_one() {
        let cache = Cache::for_tests(1 << 20, 1);
        let limit = ConnLimit::new(std::num::NonZeroUsize::MIN);
        let render = |m: &Metrics| m.render(&cache, &limit, None);
        assert!(!render(&Metrics::new()).contains("snapshot"));
        for up in [false, true] {
            let metrics = Metrics::new();
            metrics.snapshot.set(up).unwrap();
            let line = format!("gauge\noxicache_snapshot_up {}\n", u8::from(up));
            assert!(render(&metrics).contains(&line));
        }
    }
}
