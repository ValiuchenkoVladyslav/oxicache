//! `hitratio check`: the engine's hit ratio on every synthetic workload,
//! against the one written down in `expected.txt`. CI runs it, so that a
//! change that costs hits is seen when it is made.
//!
//! The trace, the hash seeds and the order of the calls are fixed, so an
//! engine that decides the same gives the same numbers every time. One
//! that decides otherwise for no better or worse (another hash, another
//! order of the slots) moves them by a little, as another seed does: that
//! much a row may lose, and it is measured on several seeds to keep it small.

use std::fmt::Write as _;
use std::process::Command;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

const FILE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/expected.txt");
const REQUESTS: &str = "4000000";
const SEEDS: usize = 3;

/// A line of `expected.txt`.
struct Row {
    /// Capacity in bytes / shards, as `hitratio lib` takes it.
    size: String,
    /// The workload, and after an `@` how many requests apart the server's
    /// background maintenance runs (`MAINT`); without one it does not.
    workload: String,
    /// Hit ratio in percent, and by how many points it may be lower.
    expected: f64,
    slack: f64,
}

impl Row {
    fn parse(line: &str) -> Option<Self> {
        let mut f = line.split_whitespace();
        let row = Self {
            size: f.next()?.into(),
            workload: f.next()?.into(),
            expected: f.next()?.parse().ok()?,
            slack: f.next()?.parse().ok()?,
        };
        f.next().is_none().then_some(row)
    }

    /// The hit ratio with one hash seed, in percent. In a process of its
    /// own: the slab is the process's, and caches side by side share it.
    fn run(&self, seed: usize) -> f64 {
        let (workload, maint) = self
            .workload
            .split_once('@')
            .unwrap_or((&self.workload, "0"));
        let out = Command::new(std::env::current_exe().unwrap())
            .args(["lib", &self.size, workload, REQUESTS])
            .env("MAINT", maint)
            .env_remove("VALUE_LEN")
            .env("HASH_SEED", seed.to_string())
            .output()
            .unwrap();
        let text = String::from_utf8_lossy(&out.stdout);
        let count = |name| -> Option<f64> {
            let mut fields = text.split_whitespace();
            fields.find_map(|f| f.strip_prefix(name))?.parse().ok()
        };
        match (out.status.success(), count("hits="), count("total=")) {
            (true, Some(hits), Some(total)) => 100.0 * hits / total,
            _ => panic!(
                "{} {}: {text}{}",
                self.size,
                self.workload,
                String::from_utf8_lossy(&out.stderr)
            ),
        }
    }
}

/// Each row's hit ratio, the mean over the seeds, as many runs at a time as
/// there are CPUs.
fn measure(rows: &[Row]) -> Vec<f64> {
    let sums = Mutex::new(vec![0.0; rows.len()]);
    let next = AtomicUsize::new(0);
    std::thread::scope(|s| {
        for _ in 0..std::thread::available_parallelism().map_or(1, |n| n.get()) {
            s.spawn(|| {
                loop {
                    let i = next.fetch_add(1, Relaxed);
                    let Some(row) = rows.get(i / SEEDS) else {
                        return;
                    };
                    let ratio = row.run(i % SEEDS + 1);
                    sums.lock().unwrap()[i / SEEDS] += ratio;
                }
            });
        }
    });
    let sums = sums.into_inner().unwrap();
    sums.into_iter().map(|sum| sum / SEEDS as f64).collect()
}

/// Run the check; with `update`, write what was measured as what to expect
/// from now on. Whether every row was as high as expected.
pub fn check(update: bool) -> bool {
    let text = std::fs::read_to_string(FILE).unwrap();
    let is_row = |l: &str| !l.is_empty() && !l.starts_with('#');
    let rows: Vec<Row> = text
        .lines()
        .filter(|l| is_row(l))
        .map(|l| Row::parse(l).unwrap_or_else(|| panic!("{FILE}: {l:?}")))
        .collect();
    assert!(!rows.is_empty(), "{FILE}: nothing to check");
    let got = measure(&rows);

    println!("hit ratio, %        workload  expected     got   change  allowed");
    let (mut low, mut high) = (0, 0);
    for (r, got) in rows.iter().zip(&got) {
        // To the three places the file has; `+ 0.0` turns -0 into 0.
        let change = ((got - r.expected) * 1e3).round() / 1e3 + 0.0;
        let note = if change < -r.slack {
            low += 1;
            "  LOWER THAN EXPECTED"
        } else if change > r.slack {
            high += 1;
            "  higher"
        } else {
            ""
        };
        println!(
            "{:<18}  {:>8}  {:>8.3}  {got:>6.3}  {change:>+7.3}  {:>7.2}{note}",
            r.size, r.workload, r.expected, -r.slack
        );
    }
    if update {
        let mut out = String::new();
        let mut measured = rows.iter().zip(got);
        for line in text.lines() {
            if is_row(line) {
                let (r, got) = measured.next().unwrap();
                let (size, workload, slack) = (&r.size, &r.workload, r.slack);
                writeln!(out, "{size:<10}  {workload:<8}  {got:.3}  {slack:.2}").unwrap();
            } else {
                writeln!(out, "{line}").unwrap();
            }
        }
        std::fs::write(FILE, out).unwrap();
        println!("\nwritten to {FILE}");
        return true;
    }
    if high > 0 {
        println!("\n{high} higher than expected: keep it with `hitratio check update`");
    }
    if low > 0 {
        println!("\n{low} of {} lower than expected", rows.len());
    }
    low == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rows_are_read_whole_or_not_at_all() {
        let r = Row::parse("28000000/1  zipf  80.450  0.10").unwrap();
        assert_eq!((&*r.size, &*r.workload), ("28000000/1", "zipf"));
        assert_eq!((r.expected, r.slack), (80.45, 0.1));
        for bad in ["28000000/1 zipf 80.4", "a b 1 2 3", "a b c 0.1"] {
            assert!(Row::parse(bad).is_none(), "{bad}");
        }
    }
}
