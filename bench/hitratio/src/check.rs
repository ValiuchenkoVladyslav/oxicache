//! `hitratio check`: the engine's hit ratio on every synthetic workload,
//! against the one written down in `expected.txt`. CI runs it, so that no
//! change of it goes unseen. `check large` does it for values of many sizes,
//! up to 4 MiB (`expected-large.txt`), and `check traces` for production
//! traces (`expected-traces.txt`), which `traces.sh` fetches: each of these
//! rows has the share of the bytes that hit as well, since to keep one large
//! value costs many small ones.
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

const DIR: &str = env!("CARGO_MANIFEST_DIR");
const REQUESTS: usize = 4_000_000;
/// Of a workload with large values: as much to copy.
const REQUESTS_FEW: usize = 1_000_000;
const REQUESTS_MIXED: usize = 200_000;
const SEEDS: usize = 3;
/// The longest value a trace's replay stores: what a request to the server has
/// room for.
const MAX_VALUE: &str = "67107840";
/// Requests a second to a server, whose maintenance runs on time.
const RATE: &str = "40000";
/// Servers at a time: little work each at that rate.
const SERVERS: usize = 4;
/// Replays of a CDN's trace at a time. Nothing holds the memory of one to its
/// capacity, and with values of up to 64 MiB what is evicted and not freed yet
/// comes to 5 GB.
const CDNS: usize = 2;

/// What to check: each has a file of its own.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum List {
    /// Values of 200 bytes, in process and by a server.
    Small,
    /// Values of many sizes, some of them large.
    Large,
    /// Production traces.
    Traces,
}

impl List {
    fn file(self) -> String {
        let name = match self {
            List::Small => "expected.txt",
            List::Large => "expected-large.txt",
            List::Traces => "expected-traces.txt",
        };
        format!("{DIR}/{name}")
    }

    /// The arguments that ask for it.
    fn args(self) -> &'static str {
        match self {
            List::Small => "check",
            List::Large => "check large",
            List::Traces => "check traces",
        }
    }
}

/// Hit ratios in percent: of the requests, and of their bytes if the row has that.
#[derive(Clone, Copy, PartialEq, Debug)]
struct Ratios {
    hits: f64,
    bytes: Option<f64>,
}

/// A line of an `expected` file.
struct Row {
    /// Capacity in bytes / shards, as `hitratio lib` takes it; without
    /// shards, the `--capacity` of a server.
    size: String,
    /// The workload, or the name of a trace, and after an `@` how many requests
    /// apart the server's background maintenance runs (`MAINT`); without one it
    /// does not.
    workload: String,
    /// For a server, the lowest that passes.
    expected: Ratios,
}

/// The file that `traces.sh` keeps the trace `name` in, and how many requests
/// it has: `<name>.<requests>.zst`.
fn trace_file(name: &str) -> (String, usize) {
    let dir = format!("{DIR}/traces");
    let lines = |file: &str| -> Option<usize> {
        let rest = file.strip_prefix(name)?.strip_prefix('.')?;
        rest.strip_suffix(".zst")?.parse().ok()
    };
    let list = std::fs::read_to_string(format!("{DIR}/traces.txt")).unwrap();
    let listed = list.lines().find_map(|l| {
        let mut f = l.split_whitespace();
        (f.next()? == name).then(|| f.next()?.parse::<usize>().ok())?
    });
    let listed = listed.unwrap_or_else(|| panic!("no trace {name} in traces.txt"));
    let files = std::fs::read_dir(&dir).into_iter().flatten().flatten();
    let mut names = files.filter_map(|f| f.file_name().into_string().ok());
    match names.find(|f| lines(f) == Some(listed)) {
        Some(file) => (format!("{dir}/{file}"), listed),
        None => panic!("no {name}.{listed}.zst in {dir}: run bench/hitratio/traces.sh"),
    }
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
        let (size, workload) = (f.next()?.into(), f.next()?.into());
        let hits = f.next()?.trim_prefix(">=").parse().ok()?;
        let bytes = f.next().map(str::parse).transpose().ok()?;
        let row = Self {
            size,
            workload,
            expected: Ratios { hits, bytes },
        };
        let floor = line.contains(">=");
        let fits = floor == row.on_server() && !(floor && bytes.is_some());
        (f.next().is_none() && fits).then_some(row)
    }

    fn on_server(&self) -> bool {
        !self.size.contains('/')
    }

    fn of_a_cdn(&self) -> bool {
        self.workload.starts_with("oracle-cdn-")
    }

    /// The line of the file for this row if `got` is what to expect.
    fn line(&self, got: Ratios) -> String {
        let (size, workload, hits) = (&self.size, &self.workload, got.hits);
        match got.bytes {
            None => format!("{size:<10}  {workload:<10}  {hits:.3}"),
            Some(b) => format!("{size:<13}  {workload:<18}  {hits:>6.3}  {b:>6.3}"),
        }
    }

    /// The hit ratios with one hash seed. In a process of its
    /// own: the slab is the process's, and caches side by side share it.
    fn run(&self, list: List, seed: usize) -> Ratios {
        let (workload, maint) = self
            .workload
            .split_once('@')
            .unwrap_or((&self.workload, "0"));
        let mut lib = Command::new(std::env::current_exe().unwrap());
        lib.args(["lib", &self.size])
            .env("MAINT", maint)
            .env("HASH_SEED", seed.to_string());
        if list != List::Traces {
            let requests = match workload.split_once('+') {
                None => REQUESTS,
                Some((_, "few")) => REQUESTS_FEW,
                Some(_) => REQUESTS_MIXED,
            };
            return self.replay(lib.args([workload, &requests.to_string()]));
        }
        // The first fifth is warm-up, as in the scripts.
        let (file, requests) = trace_file(workload);
        let (format, _) = workload.split_once('-').expect("<format>-<name>");
        let warm = requests / 5;
        let mut zstd = Command::new("zstd")
            .args(["-dcq", &file])
            .stdout(Stdio::piped())
            .spawn()
            .expect("zstd is needed to read a trace");
        lib.args([format, &(requests - warm).to_string(), &warm.to_string()])
            .env("MAX_VALUE", MAX_VALUE)
            .stdin(zstd.stdout.take().expect("piped"));
        let got = self.replay(&mut lib);
        assert!(zstd.wait().unwrap().success(), "{file} cannot be read");
        got
    }

    /// The hit ratios of a new server.
    fn run_server(&self, binary: &str) -> Ratios {
        let (_server, addr) = Server::start(binary, &self.size);
        self.replay(
            Command::new(std::env::current_exe().unwrap())
                .args(["oxi", &addr, &self.workload, &REQUESTS.to_string()])
                .env("RATE", RATE),
        )
    }

    /// The hit ratios that `replay` prints.
    fn replay(&self, replay: &mut Command) -> Ratios {
        let out = replay
            .env_remove("VALUE_LEN")
            .env_remove("FILL")
            .output()
            .unwrap();
        let text = String::from_utf8_lossy(&out.stdout);
        let count = |name| -> Option<f64> {
            let mut fields = text.split_whitespace();
            fields.find_map(|f| f.strip_prefix(name))?.parse().ok()
        };
        // A trace has writes too, which are no requests that could hit.
        let total = count("total=").or_else(|| count("gets="));
        let bytes = (count("hit_bytes="), count("bytes="));
        match (out.status.success(), count("hits="), total, bytes) {
            (true, Some(hits), Some(total), (Some(hit_bytes), Some(bytes))) => Ratios {
                hits: 100.0 * hits / total,
                bytes: self.expected.bytes.map(|_| 100.0 * hit_bytes / bytes),
            },
            _ => panic!(
                "{} {}: {text}{}",
                self.size,
                self.workload,
                String::from_utf8_lossy(&out.stderr)
            ),
        }
    }
}

impl Ratios {
    /// The mean of a row's runs, to the three places the file has. They are to
    /// be in the order of their seeds: added up in another, the sum may differ
    /// in its last bit, which is enough to round a tie the other way.
    fn mean(runs: &[Self]) -> Self {
        let mean = |of: fn(&Self) -> Option<f64>| -> Option<f64> {
            let sum = runs.iter().map(of).sum::<Option<f64>>()?;
            format!("{:.3}", sum / runs.len() as f64).parse().ok()
        };
        Self {
            hits: mean(|r| Some(r.hits)).expect("a number"),
            bytes: mean(|r| r.bytes),
        }
    }
}

/// The mean of `runs` runs of each row, `threads` runs at a time.
fn mean(
    rows: &[&Row],
    runs: usize,
    threads: usize,
    run: impl Fn(&Row, usize) -> Ratios + Sync,
) -> Vec<Ratios> {
    let none = Ratios {
        hits: f64::NAN,
        bytes: None,
    };
    let all = Mutex::new(vec![none; rows.len() * runs]);
    let next = AtomicUsize::new(0);
    std::thread::scope(|s| {
        for _ in 0..threads {
            s.spawn(|| {
                loop {
                    let i = next.fetch_add(1, Relaxed);
                    let Some(row) = rows.get(i / runs) else {
                        return;
                    };
                    let got = run(row, i % runs);
                    all.lock().unwrap()[i] = got;
                }
            });
        }
    });
    let all = all.into_inner().unwrap();
    all.chunks(runs).map(Ratios::mean).collect()
}

/// Each row's hit ratio: in-process the mean over the seeds, as many runs at
/// a time as there are CPUs; then those that need much memory, fewer at a time;
/// then those of the servers.
fn measure(list: List, rows: &[Row]) -> Vec<Ratios> {
    let cpus = std::thread::available_parallelism().map_or(1, |n| n.get());
    let (servers, lib): (Vec<&Row>, Vec<&Row>) = rows.iter().partition(|r| r.on_server());
    let (cdns, lib): (Vec<&Row>, Vec<&Row>) = lib.into_iter().partition(|r| r.of_a_cdn());
    let run = |row: &Row, i| row.run(list, i + 1);
    let mut lib = mean(&lib, SEEDS, cpus, run).into_iter();
    let mut cdns = mean(&cdns, SEEDS, CDNS.min(cpus), run).into_iter();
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
            } else if r.of_a_cdn() {
                cdns.next()
            } else {
                lib.next()
            }
            .unwrap()
        })
        .collect()
}

/// Run the check; with `update`, write what was measured as what to expect
/// from now on. Whether every row was as expected.
pub fn check(list: List, update: bool) -> bool {
    let file = list.file();
    let text = std::fs::read_to_string(&file).unwrap();
    let is_row = |l: &str| !l.is_empty() && !l.starts_with('#');
    let rows: Vec<Row> = text
        .lines()
        .filter(|l| is_row(l))
        .map(|l| Row::parse(l).unwrap_or_else(|| panic!("{file}: {l:?}")))
        .collect();
    assert!(!rows.is_empty(), "{file}: nothing to check");
    let got = measure(list, &rows);

    println!("hit ratio, %                 workload  expected     got   change");
    let (mut low, mut high) = (0, 0);
    for (r, got) in rows.iter().zip(&got) {
        let bytes = r.expected.bytes.zip(got.bytes);
        let both = [Some((r.expected.hits, got.hits)), bytes];
        for (i, (expected, got)) in both.into_iter().flatten().enumerate() {
            // Both have three places; `+ 0.0` turns -0 into 0.
            let change = ((got - expected) * 1e3).round() / 1e3 + 0.0;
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
            let (size, workload) = match i {
                0 => (&*r.size, &*r.workload),
                _ => ("", "of the bytes"),
            };
            println!(
                "{size:<18}  {workload:>17}  {expected:>8.3}  {got:>6.3}  {change:>+7.3}{note}"
            );
        }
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
        std::fs::write(&file, out).unwrap();
        println!("\nwritten to {file}");
        return true;
    }
    if low + high > 0 {
        println!(
            "\n{low} lower than expected and {high} higher, in {} rows. If the change is\n\
             meant to do that, write it down with `cargo run --release -- {} update`\n\
             (floors by hand)",
            rows.len(),
            list.args()
        );
    }
    low + high == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A tie between two numbers of three places comes out as the file has it,
    /// so that the row that was written passes: 82.0425, of oracle-52.
    #[test]
    fn a_mean_is_what_the_file_would_have() {
        let run = |hits: f64| Ratios {
            hits: 100.0 * hits / 1.6e6,
            bytes: Some(hits / 1e6),
        };
        let runs = [1312379.0, 1312658.0, 1313003.0].map(run);
        let mean = Ratios::mean(&runs);
        let row = Row::parse("5242880/16  oracle-52  0  0").unwrap();
        assert_eq!(Row::parse(&row.line(mean)).unwrap().expected, mean);
        assert!((mean.hits - 82.0425).abs() < 0.0006);
        assert_eq!(mean.bytes, Some(1.313));
    }

    #[test]
    fn rows_are_read_whole_or_not_at_all() {
        let r = Row::parse("28000000/1  zipf  80.450").unwrap();
        assert_eq!((&*r.size, &*r.workload), ("28000000/1", "zipf"));
        let only = |hits| Ratios { hits, bytes: None };
        assert_eq!(r.expected, only(80.45));
        let r = Row::parse(&r.line(only(80.5))).unwrap();
        assert_eq!((&*r.workload, r.expected), ("zipf", only(80.5)));
        let r = Row::parse("67108864/64  scan+few@500  80.450  9.125").unwrap();
        let both = Ratios {
            hits: 80.45,
            bytes: Some(9.125),
        };
        assert_eq!((&*r.workload, r.expected), ("scan+few@500", both));
        assert_eq!(Row::parse(&r.line(both)).unwrap().expected, both);
        let r = Row::parse("32M  shift  >=74.500").unwrap();
        assert!(r.on_server());
        assert_eq!(r.expected, only(74.5));
        for bad in [
            "28000000/1 zipf",
            "a/1 b 1 2 3",
            "a/1 b 1 c",
            "32M b >=1 2",
            "a/1 b c",
            "32M b 1",
            "a/1 b >=1",
        ] {
            assert!(Row::parse(bad).is_none(), "{bad}");
        }
    }
}
