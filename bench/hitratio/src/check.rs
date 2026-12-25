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
//! enough for another admission policy to go in or out unseen.
//!
//! These runs leave out the ceiling the server keeps its whole process
//! under: how much memory is resident is the kernel's to say. So
//! `shift`, which loses the most when that goes wrong and is the steadiest
//! when it does not, is replayed against `oxicache-server` too, which must not
//! come out below a floor.

use std::fmt::Write as _;
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::{Duration, Instant};

const FILE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/expected.txt");
const REQUESTS: &str = "4000000";
const SEEDS: usize = 3;
/// Requests a second to a server, whose maintenance runs on time.
const RATE: &str = "40000";
/// Servers at a time: little work each at that rate.
const SERVERS: usize = 4;

/// A line of `expected.txt`.
struct Row {
    /// Capacity in bytes / shards, as `hitratio lib` takes it; without
    /// shards, the `--capacity` of a server.
    size: String,
    /// The workload, and after an `@` how many requests apart the server's
    /// background maintenance runs (`MAINT`); without one it does not.
    workload: String,
    /// Hit ratio in percent; for a server, the lowest that passes.
    expected: f64,
}

/// A server of this tree, stopped when dropped.
struct Server(Child);

impl Server {
    /// Build the server and return where it is.
    fn build() -> String {
        let dir = env!("CARGO_MANIFEST_DIR");
        let target = format!("{dir}/target/server");
        let built = Command::new("cargo")
            .args(["build", "--release", "--locked", "-p", "oxicache-server"])
            .args(["--target-dir", &target])
            .current_dir(format!("{dir}/../.."))
            .status()
            .unwrap();
        assert!(built.success(), "oxicache-server does not build");
        format!("{target}/release/oxicache-server")
    }

    /// Start `binary` with `capacity`; returns it and its address once it
    /// accepts connections.
    fn start(binary: &str, capacity: &str) -> (Self, String) {
        let free = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = free.local_addr().unwrap().to_string();
        drop(free);
        let child = Command::new(binary)
            .args(["--token", "t", "--zone", "a", "--tcp-addr", &addr])
            .args(["--capacity", capacity])
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        let server = Self(child);
        let end = Instant::now() + Duration::from_secs(10);
        while TcpStream::connect(&addr).is_err() {
            assert!(Instant::now() < end, "no server on {addr}");
            std::thread::sleep(Duration::from_millis(20));
        }
        (server, addr)
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Row {
    fn parse(line: &str) -> Option<Self> {
        let mut f = line.split_whitespace();
        let row = Self {
            size: f.next()?.into(),
            workload: f.next()?.into(),
            expected: {
                let field = f.next()?;
                field.strip_prefix(">=").unwrap_or(field).parse().ok()?
            },
        };
        let floor = line.contains(">=");
        (f.next().is_none() && floor == row.on_server()).then_some(row)
    }

    fn on_server(&self) -> bool {
        !self.size.contains('/')
    }

    /// The line of `expected.txt` for this row with a hit ratio of `got`.
    fn line(&self, got: f64) -> String {
        let (size, workload) = (&self.size, &self.workload);
        format!("{size:<10}  {workload:<10}  {got:.3}")
    }

    /// The hit ratio with one hash seed, in percent. In a process of its
    /// own: the slab is the process's, and caches side by side share it.
    fn run(&self, seed: usize) -> f64 {
        let (workload, maint) = self
            .workload
            .split_once('@')
            .unwrap_or((&self.workload, "0"));
        self.replay(
            Command::new(std::env::current_exe().unwrap())
                .args(["lib", &self.size, workload, REQUESTS])
                .env("MAINT", maint)
                .env("HASH_SEED", seed.to_string()),
        )
    }

    /// The hit ratio of a new server, in percent.
    fn run_server(&self, binary: &str) -> f64 {
        let (_server, addr) = Server::start(binary, &self.size);
        self.replay(
            Command::new(std::env::current_exe().unwrap())
                .args(["oxi", &addr, &self.workload, REQUESTS])
                .env("RATE", RATE),
        )
    }

    /// The hit ratio that `replay` prints, in percent.
    fn replay(&self, replay: &mut Command) -> f64 {
        let out = replay.env_remove("VALUE_LEN").output().unwrap();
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

/// The mean of `runs` runs of each row, `threads` runs at a time.
fn mean(
    rows: &[&Row],
    runs: usize,
    threads: usize,
    run: impl Fn(&Row, usize) -> f64 + Sync,
) -> Vec<f64> {
    let sums = Mutex::new(vec![0.0; rows.len()]);
    let next = AtomicUsize::new(0);
    std::thread::scope(|s| {
        for _ in 0..threads {
            s.spawn(|| {
                loop {
                    let i = next.fetch_add(1, Relaxed);
                    let Some(row) = rows.get(i / runs) else {
                        return;
                    };
                    let ratio = run(row, i % runs);
                    sums.lock().unwrap()[i / runs] += ratio;
                }
            });
        }
    });
    let sums = sums.into_inner().unwrap();
    sums.into_iter().map(|sum| sum / runs as f64).collect()
}

/// Each row's hit ratio: in-process the mean over the seeds, as many runs at
/// a time as there are CPUs; then those of the servers.
fn measure(rows: &[Row]) -> Vec<f64> {
    let (servers, lib): (Vec<&Row>, Vec<&Row>) = rows.iter().partition(|r| r.on_server());
    let cpus = std::thread::available_parallelism().map_or(1, |n| n.get());
    let mut lib = mean(&lib, SEEDS, cpus, |row, i| row.run(i + 1)).into_iter();
    let mut servers = if servers.is_empty() {
        Vec::new()
    } else {
        let binary = Server::build();
        mean(&servers, 1, SERVERS, |row, _| row.run_server(&binary))
    }
    .into_iter();
    rows.iter()
        .map(|r| {
            if r.on_server() {
                servers.next()
            } else {
                lib.next()
            }
            .unwrap()
        })
        .collect()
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

    println!("hit ratio, %          workload  expected     got   change");
    let (mut low, mut high) = (0, 0);
    for (r, got) in rows.iter().zip(&got) {
        // To the three places the file has; `+ 0.0` turns -0 into 0.
        let change = ((got - r.expected) * 1e3).round() / 1e3 + 0.0;
        let note = if change < 0.0 {
            low += 1;
            "  LOWER"
        } else if r.on_server() {
            "  (a floor)"
        } else if change > 0.0 {
            high += 1;
            "  HIGHER"
        } else {
            ""
        };
        println!(
            "{:<18}  {:>10}  {:>8.3}  {got:>6.3}  {change:>+7.3}{note}",
            r.size, r.workload, r.expected
        );
    }
    if update {
        let mut out = String::new();
        let mut measured = rows.iter().zip(got);
        for line in text.lines() {
            if is_row(line) {
                let (r, got) = measured.next().unwrap();
                // A floor is for whoever sets it to choose.
                let new = if r.on_server() {
                    line.into()
                } else {
                    r.line(got)
                };
                writeln!(out, "{new}").unwrap();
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
             meant to do that, write it down with `cargo run --release -- check update`\n\
             (floors by hand)",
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
        assert_eq!(r.expected, 80.45);
        let r = Row::parse(&r.line(80.5)).unwrap();
        assert_eq!((&*r.workload, r.expected), ("zipf", 80.5));
        let r = Row::parse("32M  shift  >=74.500").unwrap();
        assert!(r.on_server());
        assert_eq!(r.expected, 74.5);
        for bad in [
            "28000000/1 zipf",
            "a/1 b 1 2",
            "a/1 b c",
            "32M b 1",
            "a/1 b >=1",
        ] {
            assert!(Row::parse(bad).is_none(), "{bad}");
        }
    }
}
