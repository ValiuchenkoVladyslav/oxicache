//! What is written to the logs, and what of them a snapshot is kept with.
//!
//! All of it is little-endian. An entry starts with a [`Stamp`]: how it is
//! written, a few bytes of the hash of a fixed text, by which a server knows
//! that it was made with its own seed, and who wrote it. Then come the hashes
//! of keys, or in the state log a byte that says whether the writer is away. The
//! two together are an entry's *body*.

use std::ops::{Index, IndexMut};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use super::outbox::To;

/// How entries are written, and what the hashes in them are.
const VERSION: u8 = 1;

/// Its hash tells seeds and hash functions apart.
const FIXED_TEXT: &[u8] = b"oxicache invalidation log";

/// Who writes with which seed: what every entry of a server starts with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stamp {
    /// Of the hash of [`FIXED_TEXT`].
    pub check: [u8; 4],
    /// The hash of the server's zone and name.
    pub writer: u64,
}

impl Stamp {
    pub const LEN: usize = 1 + 4 + 8;

    /// Of the server `name` of `zone`, which hashes with `hash`. Another zone may
    /// have one of the same name.
    pub fn new(hash: impl Fn(&[u8]) -> u64, name: &str, zone: &str) -> Self {
        let [a, b, c, d, ..] = hash(FIXED_TEXT).to_le_bytes();
        Self {
            check: [a, b, c, d],
            // Neither has a space in it.
            writer: hash(format!("{zone} {name}").as_bytes()),
        }
    }

    pub fn encode(&self) -> [u8; Self::LEN] {
        let mut b = [VERSION; Self::LEN];
        b[1..5].copy_from_slice(&self.check);
        b[5..].copy_from_slice(&self.writer.to_le_bytes());
        b
    }

    /// The stamp `b` starts with and what follows it; `None` for what no server
    /// of this version wrote.
    pub fn decode(b: &[u8]) -> Option<(Self, &[u8])> {
        let (head, rest) = b.split_first_chunk::<{ Self::LEN }>()?;
        let stamp = Self {
            check: head[1..5].try_into().expect("four bytes"),
            writer: u64::from_le_bytes(head[5..].try_into().expect("eight bytes")),
        };
        (head[0] == VERSION).then_some((stamp, rest))
    }
}

/// The hashes in `b`, which follow a [`Stamp`].
pub fn hashes(b: &[u8]) -> impl Iterator<Item = u64> + '_ {
    b.as_chunks::<8>().0.iter().map(|h| u64::from_le_bytes(*h))
}

/// What a server says of itself to the others of its zone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum State {
    /// Nothing any more: what it said expired. No server writes this.
    Expired,
    /// It is about to stop, or has: others take its keys.
    Away,
    /// It serves its keys again.
    Back,
}

impl State {
    pub fn encode(self) -> u8 {
        match self {
            Self::Expired => 0,
            Self::Away => 1,
            Self::Back => 2,
        }
    }

    pub fn decode(b: &[u8]) -> Option<Self> {
        match b {
            [0] => Some(Self::Expired),
            [1] => Some(Self::Away),
            [2] => Some(Self::Back),
            _ => None,
        }
    }
}

/// How far a log was read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Mark {
    /// The number of the first entry not read yet; `None` if only the time it is
    /// to be looked for from is known.
    pub next: Option<u64>,
    /// When the last entry read was written, in nanoseconds since 1970 by the
    /// broker's clock; with Kafka, the latest of any that was read.
    pub time: u64,
}

impl Mark {
    pub fn at(next: u64, time: u64) -> Self {
        Self {
            next: Some(next),
            time,
        }
    }

    /// To read on from `time`, whatever entry that is.
    pub fn since(time: u64) -> Self {
        Self { next: None, time }
    }
}

/// Where the general log and the zone's were left: the note a snapshot is kept
/// with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Marks {
    pub general: Mark,
    pub zone: Mark,
}

impl Index<To> for Marks {
    type Output = Mark;

    fn index(&self, to: To) -> &Mark {
        match to {
            To::General => &self.general,
            To::Zone => &self.zone,
        }
    }
}

impl IndexMut<To> for Marks {
    fn index_mut(&mut self, to: To) -> &mut Mark {
        match to {
            To::General => &mut self.general,
            To::Zone => &mut self.zone,
        }
    }
}

impl Marks {
    const LEN: usize = 8 + 2 * 16;

    /// `source` tells these logs from others, and is to be the same when the
    /// marks are read.
    pub fn encode(&self, source: u64) -> Vec<u8> {
        let mut b = Vec::with_capacity(Self::LEN);
        b.extend_from_slice(&source.to_le_bytes());
        for mark in [self.general, self.zone] {
            // No log gets that far.
            b.extend_from_slice(&mark.next.unwrap_or(u64::MAX).to_le_bytes());
            b.extend_from_slice(&mark.time.to_le_bytes());
        }
        b
    }

    pub fn decode(b: &[u8], source: u64) -> Option<Self> {
        let words: Vec<u64> = hashes(b).collect();
        let &[of, general, general_time, zone, zone_time] = &words[..] else {
            return None;
        };
        let mark = |next, time| Mark {
            next: (next != u64::MAX).then_some(next),
            time,
        };
        (b.len() == Self::LEN && of == source).then_some(Self {
            general: mark(general, general_time),
            zone: mark(zone, zone_time),
        })
    }
}

/// `d` in nanoseconds.
pub fn nanos(d: Duration) -> u64 {
    u64::try_from(d.as_nanos()).unwrap_or(u64::MAX)
}

/// This server's clock, as a [`Mark`]'s time.
pub fn now() -> u64 {
    nanos(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stamps_come_back_as_they_were() {
        let hash = |b: &[u8]| {
            b.iter()
                .fold(7, |h: u64, &b| h.wrapping_mul(31).wrapping_add(b.into()))
        };
        let stamp = Stamp::new(hash, "cache-0", "eu");
        assert_ne!(stamp, Stamp::new(hash, "cache-1", "eu"));
        let mut b = stamp.encode().to_vec();
        b.extend_from_slice(&5u64.to_le_bytes());
        b.extend_from_slice(&6u64.to_le_bytes());
        let (read, rest) = Stamp::decode(&b).unwrap();
        assert_eq!(read, stamp);
        assert_eq!(hashes(rest).collect::<Vec<_>>(), [5, 6]);
        assert_eq!(Stamp::decode(&b[..12]), None);
        b[0] = VERSION + 1;
        assert_eq!(Stamp::decode(&b), None);
        for state in [State::Expired, State::Away, State::Back] {
            assert_eq!(State::decode(&[state.encode()]), Some(state));
        }
        assert_eq!(State::decode(&[]), None);
        assert_eq!(State::decode(&[3]), None);
    }

    #[test]
    fn marks_come_back_for_the_same_logs() {
        let marks = Marks {
            general: Mark::at(0, 5),
            zone: Mark::since(9),
        };
        let b = marks.encode(77);
        assert_eq!(Marks::decode(&b, 77), Some(marks));
        assert_eq!(Marks::decode(&b, 78), None);
        assert_eq!(Marks::decode(&b[1..], 77), None);
        assert_eq!(Marks::decode(&[], 77), None);
    }
}
