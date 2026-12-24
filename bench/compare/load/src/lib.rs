//! What the two generators share: the protocols, and how the server's CPU
//! time and memory are read from outside it.

pub mod proto;

/// xorshift; any seed but 0.
pub struct Rng(pub u64);

impl Rng {
    // Not an iterator's: it never ends.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    /// One of `n`, each as likely.
    pub fn below(&mut self, n: usize) -> u32 {
        (((self.next() >> 32) * n as u64) >> 32) as u32
    }
}

/// Clock ticks of CPU: the server's own (user, system), and what the whole
/// machine was busy.
pub fn cpu(pid: u32) -> [u64; 3] {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).expect("the server runs");
    // The name, in parentheses, may hold spaces.
    let f: Vec<&str> = stat[stat.rfind(')').unwrap() + 2..].split(' ').collect();
    let all = std::fs::read_to_string("/proc/stat").unwrap();
    let all: Vec<u64> = all
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .skip(1)
        .map(|n| n.parse().unwrap())
        .collect();
    // user nice system idle iowait irq softirq steal
    let busy = all[0] + all[1] + all[2] + all[5] + all[6];
    [f[11].parse().unwrap(), f[12].parse().unwrap(), busy]
}

/// Nanoseconds the server's threads have run, user and system: finer than
/// [`cpu`]'s ticks, for short runs.
pub fn ran(pid: u32) -> u64 {
    std::fs::read_dir(format!("/proc/{pid}/task"))
        .expect("the server runs")
        .filter_map(|t| std::fs::read_to_string(t.ok()?.path().join("schedstat")).ok())
        .map(|s| s.split(' ').next().unwrap().parse::<u64>().unwrap())
        .sum()
}

/// `VmRSS` and `VmHWM`, in MiB.
pub fn memory(pid: u32) -> [f64; 2] {
    let s = std::fs::read_to_string(format!("/proc/{pid}/status")).expect("the server runs");
    ["VmRSS:", "VmHWM:"].map(|name| {
        let l = s.lines().find(|l| l.starts_with(name)).unwrap();
        l.split_whitespace().nth(1).unwrap().parse::<f64>().unwrap() / 1024.0
    })
}

/// Resident memory now, in MiB. Cheaper to ask for than [`memory`].
pub fn resident(pid: u32) -> f64 {
    let s = std::fs::read_to_string(format!("/proc/{pid}/statm")).expect("the server runs");
    let pages: f64 = s.split(' ').nth(1).unwrap().parse().unwrap();
    // SAFETY: takes no pointers.
    pages * unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as f64 / (1 << 20) as f64
}
