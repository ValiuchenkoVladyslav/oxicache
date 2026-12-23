//! `hitratio check`: the engine's hit ratio on every synthetic workload,
//! against the one written down in `expected.txt`. CI runs it, so that no
//! change of it goes unseen.
//!
//! The trace, the hash seeds and the order of the calls are fixed, so an
//! engine that decides the same gives the same numbers every time, on
//! GitHub's machines too: any other number fails, a higher one as well. One
//! that decides otherwise for no better or worse (another hash, another order
//! of the slots) moves them by a little, as another seed does. That is for
//! whoever makes the change to judge and to write down (`update`), not for
//! the check to let pass: an allowance wide enough for it was also wide
//! enough for the admission policy to be undone unseen.
//!
//! Only what the background maintenance does depends on the machine, as it
//! goes by the process's peak memory. Rows that have it may be off by a
//! little ([`Row::slack`]).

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
    /// Hit ratio in percent.
    expected: f64,
    /// By how many points it may be off: 0 without maintenance.
    slack: f64,
}

impl Row {
    fn parse(line: &str) -> Option<Self> {
        let mut f = line.split_whitespace();
        let (size, workload) = (f.next()?, f.next()?);
        let row = Self {
            size: size.into(),
            workload: workload.into(),
            expected: f.next()?.parse().ok()?,
            slack: match workload.contains('@') {
                true => f.next()?.parse().ok()?,
                false => 0.0,
            },
        };
        f.next().is_none().then_some(row)
    }

    /// The line of `expected.txt` for this row with a hit ratio of `got`.
    fn line(&self, got: f64) -> String {
        let (size, workload) = (&self.size, &self.workload);
        let mut line = format!("{size:<10}  {workload:<10}  {got:.3}");
        if self.slack > 0.0 {
            write!(line, "  {:.2}", self.slack).unwrap();
        }
        line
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
/// from now on. Whether every row was as expected.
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

    println!("hit ratio, %          workload  expected     got   change  allowed");
    let (mut low, mut high) = (0, 0);
    for (r, got) in rows.iter().zip(&got) {
        // To the three places the file has; `+ 0.0` turns -0 into 0.
        let change = ((got - r.expected) * 1e3).round() / 1e3 + 0.0;
        let note = if change < -r.slack {
            low += 1;
            "  LOWER"
        } else if change > r.slack {
            high += 1;
            "  HIGHER"
        } else {
            ""
        };
        println!(
            "{:<18}  {:>10}  {:>8.3}  {got:>6.3}  {change:>+7.3}  {:>7.2}{note}",
            r.size, r.workload, r.expected, r.slack
        );
    }
    if update {
        let mut out = String::new();
        let mut measured = rows.iter().zip(got);
        for line in text.lines() {
            if is_row(line) {
                let (r, got) = measured.next().unwrap();
                writeln!(out, "{}", r.line(got)).unwrap();
            } else {
                writeln!(out, "{line}").unwrap();
            }
        }
        std::fs::write(FILE, out).unwrap();
        println!("\nwritten to {FILE}");
        return true;
    }
    if low + high > 0 {
        println!(
            "\n{} of {} rows are not as expected: {low} lower, {high} higher. If the change is\n\
             meant to do that, write it down with `cargo run --release -- check update`",
            low + high,
            rows.len()
        );
    }
    low + high == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rows_are_read_whole_or_not_at_all() {
        let r = Row::parse("28000000/1  zipf  80.450").unwrap();
        assert_eq!((&*r.size, &*r.workload), ("28000000/1", "zipf"));
        assert_eq!((r.expected, r.slack), (80.45, 0.0));
        let r = Row::parse("33554432/4  scan@10000  48.876  0.10").unwrap();
        assert_eq!((r.expected, r.slack), (48.876, 0.1));
        assert_eq!(r.line(48.8), "33554432/4  scan@10000  48.800  0.10");
        // An allowance where nothing depends on the machine, or none where
        // something does.
        for bad in [
            "a zipf 80.4 0.1",
            "a scan@1 80.4",
            "a b",
            "a b c",
            "a b@1 1 2 3",
        ] {
            assert!(Row::parse(bad).is_none(), "{bad}");
        }
    }
}
