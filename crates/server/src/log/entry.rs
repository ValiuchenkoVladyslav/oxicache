//! What is written to the logs, and what of them a snapshot is kept with.
//!
//! All of it is little-endian. An entry starts with a [`Stamp`]: how it is
//! written and who wrote it. Then come keys, each behind its length, or in the
//! state log the writer's [`State`]. The two together are an entry's *body*.

use std::ops::{Index, IndexMut};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use oxicache_core::MAX_KEY;
use rapidhash::v3::rapidhash_v3;

use super::outbox::To;

/// How entries are written.
const VERSION: u8 = 3;

/// A number for `text` that is the same on every server, and another for other
/// texts.
pub fn number(text: &str) -> u64 {
    rapidhash_v3(text.as_bytes())
}

/// Who writes: what every entry of a server starts with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stamp {
    /// The [`number`] of the server's zone and name.
    pub writer: u64,
}

impl Stamp {
    pub const LEN: usize = 1 + 8;

    /// Of the server `name` of `zone`: another zone may have one of the same name.
    pub fn new(name: &str, zone: &str) -> Self {
        // Neither has a space in it.
        Self {
            writer: number(&format!("{zone} {name}")),
        }
    }

    pub fn encode(&self) -> [u8; Self::LEN] {
        let mut b = [VERSION; Self::LEN];
        b[1..].copy_from_slice(&self.writer.to_le_bytes());
        b
    }

    /// The stamp `b` starts with and what follows it; `None` for what no server
    /// of this version wrote.
    pub fn decode(b: &[u8]) -> Option<(Self, &[u8])> {
        let (head, rest) = b.split_first_chunk::<{ Self::LEN }>()?;
        let writer = u64::from_le_bytes(head[1..].try_into().expect("eight bytes"));
        (head[0] == VERSION).then_some((Self { writer }, rest))
    }
}

/// What comes before a key: its length.
const PREFIX: usize = size_of::<u16>();
const _: () = assert!(MAX_KEY <= u16::MAX as usize);

/// The bytes that `key` takes.
pub fn len_of(key: &[u8]) -> usize {
    PREFIX + key.len()
}

/// Append `key` to `b`. No longer one is in any cache than [`MAX_KEY`].
#[inline]
pub fn push(b: &mut Vec<u8>, key: &[u8]) {
    b.extend_from_slice(&(key.len() as u16).to_le_bytes());
    b.extend_from_slice(key);
}

/// The key that `b` starts with and what follows it; `None` if it has none.
#[inline]
pub fn split(b: &[u8]) -> Option<(&[u8], &[u8])> {
    let (len, rest) = b.split_first_chunk::<PREFIX>()?;
    rest.split_at_checked(u16::from_le_bytes(*len).into())
}

/// The keys in `b`, which follow a [`Stamp`] there.
pub fn keys(mut b: &[u8]) -> impl Iterator<Item = &[u8]> {
    std::iter::from_fn(move || {
        let (key, rest) = split(b)?;
        b = rest;
        Some(key)
    })
}

/// What a server says of itself to the others of its zone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum State {
    /// Nothing any more: what it said expired. No server writes this.
    Expired,
    /// It is about to stop, or has, and is to return with its cache: others take its
    /// keys. The number is that of the snapshot it leaves, and of no other: it may find
    /// one that is older, where a volume was missing or was put back.
    Away(u64),
    /// It serves its keys again, or is about to with an empty cache.
    Back,
}

impl State {
    pub fn encode(self) -> Vec<u8> {
        match self {
            Self::Expired => vec![0],
            Self::Away(snapshot) => [&[1], &snapshot.to_le_bytes()[..]].concat(),
            Self::Back => vec![2],
        }
    }

    pub fn decode(b: &[u8]) -> Option<Self> {
        match b {
            [0] => Some(Self::Expired),
            [1, snapshot @ ..] => {
                let snapshot = snapshot.try_into().ok()?;
                Some(Self::Away(u64::from_le_bytes(snapshot)))
            }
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

/// Where the general log and the zone's were left, and what the state log has if
/// nothing came after that: the note a snapshot is kept with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Marks {
    /// The number of the snapshot, which the "away" said for it has as well.
    pub snapshot: u64,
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
    const LEN: usize = 2 * 8 + 2 * 16;

    /// `source` tells these logs from others, and is to be the same when the
    /// marks are read.
    pub fn encode(&self, source: u64) -> Vec<u8> {
        let mut b = Vec::with_capacity(Self::LEN);
        b.extend_from_slice(&source.to_le_bytes());
        b.extend_from_slice(&self.snapshot.to_le_bytes());
        for mark in [self.general, self.zone] {
            // No log gets that far.
            b.extend_from_slice(&mark.next.unwrap_or(u64::MAX).to_le_bytes());
            b.extend_from_slice(&mark.time.to_le_bytes());
        }
        b
    }

    pub fn decode(b: &[u8], source: u64) -> Option<Self> {
        let (words, []) = b.as_chunks::<8>() else {
            return None;
        };
        let &[of, snapshot, general, general_time, zone, zone_time] = words else {
            return None;
        };
        let mark = |next, time| Mark {
            next: Some(u64::from_le_bytes(next)).filter(|n| *n != u64::MAX),
            time: u64::from_le_bytes(time),
        };
        (u64::from_le_bytes(of) == source).then_some(Self {
            snapshot: u64::from_le_bytes(snapshot),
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
        let stamp = Stamp::new("cache-0", "eu");
        assert_ne!(stamp, Stamp::new("cache-1", "eu"));
        // The same on every machine, or a server would not know its own.
        assert_eq!(stamp.writer, 9_384_430_902_866_124_448);
        let mut b = stamp.encode().to_vec();
        let written = [&b"user:1"[..], b"", &[b'k'; MAX_KEY]];
        written.iter().for_each(|key| push(&mut b, key));
        let (read, rest) = Stamp::decode(&b).unwrap();
        assert_eq!(read, stamp);
        assert!(keys(rest).eq(written));
        assert_eq!(rest.len(), written.map(len_of).iter().sum::<usize>());
        // One that is cut off is none.
        assert_eq!(keys(&rest[..rest.len() - 1]).count(), 2);
        assert_eq!(keys(&rest[..9]).count(), 1);
        assert_eq!(Stamp::decode(&b[..8]), None);
        b[0] = VERSION + 1;
        assert_eq!(Stamp::decode(&b), None);
        for state in [State::Expired, State::Away(1 << 60 | 7), State::Back] {
            assert_eq!(State::decode(&state.encode()), Some(state));
        }
        // An "away" of no snapshot, or of half a number, is none.
        for b in [&[][..], &[1], &[1; 8], &[1; 10], &[2, 0], &[3]] {
            assert_eq!(State::decode(b), None, "{b:?}");
        }
    }

    #[test]
    fn marks_come_back_for_the_same_logs() {
        let marks = Marks {
            snapshot: 3,
            general: Mark::at(0, 5),
            zone: Mark::since(9),
        };
        let b = marks.encode(77);
        assert_eq!(Marks::decode(&b, 77), Some(marks));
        assert_eq!(Marks::decode(&b, 78), None);
        assert_eq!(Marks::decode(&b[1..], 77), None);
        assert_eq!(Marks::decode(&b[..40], 77), None);
        assert_eq!(Marks::decode(&[], 77), None);
    }
}
