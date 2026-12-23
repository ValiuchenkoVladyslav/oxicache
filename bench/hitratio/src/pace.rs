//! How fast a server is driven. A replay runs far faster than the traffic it
//! records, and two kinds of server clock cannot follow it:
//!
//! - Recency is often kept in whole seconds (Valkey's LRU). A replay that
//!   turns the cache over in a second leaves it nothing to tell entries
//!   apart by. `RATE=<requests/s>` holds the replay back.
//! - A memory limit may be checked on a timer. Pogocache looks at its RSS
//!   once a second, and evicts one entry per entry it adds while the last
//!   look was over the limit: what it stores in a second that began under
//!   it, it keeps for good. A replay at full speed can leave it with several
//!   times its limit. With `PACE_PID=<pid>` and `PACE_LIMIT=<bytes>`, once
//!   that process has come within 5 % of the limit, writes are held to 5 %
//!   of the limit per second, which is then the most it can be over by
//!   each time.

use std::time::{Duration, Instant};

pub struct Pace {
    start: Instant,
    rate: Option<f64>,
    sent: usize,
    memory: Option<Memory>,
}

struct Memory {
    statm: String,
    limit: usize,
    /// When the bytes written so far are paid for; set once it is full.
    paid: Option<Instant>,
}

impl Pace {
    pub fn from_env() -> Self {
        let var = |name: &str| {
            let v = std::env::var(name).ok()?;
            Some(v.parse::<usize>().unwrap_or_else(|_| panic!("{name}={v}")))
        };
        let memory = var("PACE_PID").map(|pid| Memory {
            statm: format!("/proc/{pid}/statm"),
            limit: var("PACE_LIMIT").expect("PACE_PID needs PACE_LIMIT"),
            paid: None,
        });
        Self {
            start: Instant::now(),
            rate: var("RATE").filter(|&r| r > 0).map(|r| r as f64),
            sent: 0,
            memory,
        }
    }

    /// Wait until `requests` more may be sent.
    pub async fn before(&mut self, requests: usize) {
        if let Some(due) = self.memory.as_ref().and_then(|m| m.paid) {
            tokio::time::sleep_until(due.into()).await;
        }
        if let Some(rate) = self.rate {
            let due = self.start + Duration::from_secs_f64(self.sent as f64 / rate);
            tokio::time::sleep_until(due.into()).await;
        }
        self.sent += requests;
    }

    /// `bytes` were written.
    pub fn wrote(&mut self, bytes: usize) {
        if let Some(m) = &mut self.memory {
            if m.paid.is_none() && rss(&m.statm) < m.limit / 20 * 19 {
                return;
            }
            m.pay(Instant::now(), bytes);
        }
    }
}

impl Memory {
    fn pay(&mut self, now: Instant, bytes: usize) {
        let cost = Duration::from_secs_f64(bytes as f64 / (self.limit as f64 / 20.0));
        self.paid = Some(self.paid.map_or(now, |p| p.max(now)) + cost);
    }
}

fn rss(statm: &str) -> usize {
    let s = std::fs::read_to_string(statm).expect("the server is running");
    let pages: usize = s.split(' ').nth(1).unwrap().parse().unwrap();
    pages * 4096
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writes_are_paid_for_at_five_percent_a_second() {
        let mut m = Memory {
            statm: String::new(),
            limit: 1000,
            paid: None,
        };
        let (t, s) = (Instant::now(), Duration::from_secs(1));
        m.pay(t, 50);
        assert_eq!(m.paid, Some(t + s));
        m.pay(t, 25);
        assert_eq!(m.paid, Some(t + s + s / 2));
        // Time in which nothing was written is not saved up.
        m.pay(t + 10 * s, 50);
        assert_eq!(m.paid, Some(t + 11 * s));
    }
}
