//! The consistent-hash ring a [`Cluster`](crate::Cluster) picks a server
//! with: every key belongs to one server, and adding or losing a server
//! moves only that server's keys.
//!
//! Every client of one cluster has to agree on the mapping, so the recipe
//! is fixed and spelled out rather than tuned:
//!
//! * a hash is MurmurHash3's 32-bit x86 variant with seed 0 (the `murmur3`
//!   crate; `murmur-hash` on npm for TypeScript), which spreads
//!   near-identical server names over the whole word;
//! * each server puts [`POINTS`] points on the ring, at
//!   `hash("<name>#<i>")` for `i` in `0..POINTS`, where the name is the
//!   one the server was given ([`NodeAddr`](crate::NodeAddr)), or without
//!   one its `host:port` in [canonical](canonical) form, so that two
//!   spellings of one address (`[2001:DB8:0:0::1]:4433`,
//!   `[2001:db8::1]:4433`) are one server;
//! * points are sorted by hash, and of two points with the same hash only
//!   the one whose server name sorts first survives, so the ring does not
//!   depend on the order the servers were listed in;
//! * a key belongs to the first point at or after its own hash, wrapping
//!   round the end.
//!
//! The TypeScript client's `src/ring.ts` is the same algorithm, and
//! `testdata/ring.tsv` pins both to the same answers.

use std::fmt::Write as _;
use std::io::Write;

/// The name a server `host:port` without a name of its own is hashed
/// under, or why it is refused.
/// The TypeScript client's `canonicalName` follows the same rules, and
/// `testdata/ring.tsv` pins both to the same answers; changing them moves
/// keys, as changing the hash would.
///
/// * The port is decimal, 0 to 65535, and written without leading zeros.
/// * An IPv6 address is in brackets, and written as RFC 5952 says:
///   lowercase, no leading zeros in a group, and the longest run of two or
///   more zero groups (the first, of equal runs) as `::`. Unlike RFC 5952
///   an IPv4 tail (`::ffff:1.2.3.4`) is read but written in hex
///   (`::ffff:102:304`), as every parser prints it the same way. Zone IDs
///   (`%eth0`) are refused.
/// * An IPv4 address is four decimal octets. Forms some parsers take and
///   others do not are refused rather than guessed at: fewer octets
///   (`127.1`), and leading zeros (`010.0.0.1`, octal to some).
/// * Anything else is a host name: ASCII letters, digits, `-` and `_` in
///   dot-separated labels, lowercased, with one trailing dot dropped. A
///   last label of digits only is refused, as a mistyped address. A host
///   name is never resolved here: the ring would move with DNS.
pub(crate) fn canonical(name: &str) -> Result<String, &'static str> {
    let (host, port) = if let Some(rest) = name.strip_prefix('[') {
        let (addr, port) = rest
            .split_once("]:")
            .ok_or("an IPv6 address is written [address]:port")?;
        let groups = ipv6(addr).ok_or("not an IPv6 address")?;
        (format!("[{}]", ipv6_text(&groups)), port)
    } else {
        let (host, port) = name.rsplit_once(':').ok_or("not host:port")?;
        if host.contains(':') {
            return Err("an IPv6 address must be in brackets");
        }
        let host = if host.bytes().all(|b| b.is_ascii_digit() || b == b'.') {
            ipv4(host).ok_or("not an IPv4 address of four decimal octets")?;
            host.to_owned()
        } else {
            host_name(host).ok_or("not a host name")?
        };
        (host, port)
    };
    if port.is_empty() || port.len() > 5 || !port.bytes().all(|b| b.is_ascii_digit()) {
        return Err("the port is not a number");
    }
    let port: u32 = port.parse().expect("1-5 digits");
    if port > 65535 {
        return Err("the port is over 65535");
    }
    Ok(format!("{host}:{port}"))
}

/// Four decimal octets, each without leading zeros.
fn ipv4(s: &str) -> Option<[u8; 4]> {
    let mut out = [0u8; 4];
    let mut parts = s.split('.');
    for o in &mut out {
        let p = parts.next()?;
        if p.is_empty() || p.len() > 3 || (p.len() > 1 && p.starts_with('0')) {
            return None;
        }
        if !p.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        *o = p.parse().ok()?;
    }
    parts.next().is_none().then_some(out)
}

/// The groups of an IPv6 address: 1-4 hex digits each, at most one `::`
/// standing for one or more zero groups, and an IPv4 address in place of
/// the last two.
fn ipv6(s: &str) -> Option<[u16; 8]> {
    fn groups(part: &str, v4_last: bool) -> Option<Vec<u16>> {
        let mut out = Vec::new();
        if part.is_empty() {
            return Some(out);
        }
        let fields: Vec<&str> = part.split(':').collect();
        for (i, g) in fields.iter().enumerate() {
            if v4_last && i == fields.len() - 1 && g.contains('.') {
                let [a, b, c, d] = ipv4(g)?;
                out.push(u16::from_be_bytes([a, b]));
                out.push(u16::from_be_bytes([c, d]));
            } else if (1..=4).contains(&g.len()) && g.bytes().all(|b| b.is_ascii_hexdigit()) {
                out.push(u16::from_str_radix(g, 16).ok()?);
            } else {
                return None;
            }
        }
        Some(out)
    }
    let mut out = [0u16; 8];
    if let Some((head, tail)) = s.split_once("::") {
        if tail.contains("::") {
            return None;
        }
        let (head, tail) = (groups(head, false)?, groups(tail, true)?);
        if head.len() + tail.len() > 7 {
            return None;
        }
        out[..head.len()].copy_from_slice(&head);
        out[8 - tail.len()..].copy_from_slice(&tail);
    } else {
        let all = groups(s, true)?;
        out = all.try_into().ok()?;
    }
    Some(out)
}

/// RFC 5952 text for `groups`, all in hex.
fn ipv6_text(groups: &[u16; 8]) -> String {
    // The longest run of two or more zero groups; the first of equal ones.
    let (mut best, mut at) = (0, 0);
    let mut i = 0;
    while i < 8 {
        let start = i;
        while i < 8 && groups[i] == 0 {
            i += 1;
        }
        if i - start > best {
            (best, at) = (i - start, start);
        }
        i = i.max(start + 1);
    }
    let mut out = String::new();
    let hex = |out: &mut String, gs: &[u16]| {
        for (n, g) in gs.iter().enumerate() {
            if n > 0 {
                out.push(':');
            }
            write!(out, "{g:x}").expect("a String takes any write");
        }
    };
    if best >= 2 {
        hex(&mut out, &groups[..at]);
        out.push_str("::");
        hex(&mut out, &groups[at + best..]);
    } else {
        hex(&mut out, groups);
    }
    out
}

/// A host name, lowercased and without a trailing dot.
fn host_name(s: &str) -> Option<String> {
    let s = s.strip_suffix('.').unwrap_or(s);
    let labels: Vec<&str> = s.split('.').collect();
    let ok = labels.iter().all(|l| {
        !l.is_empty()
            && l.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    });
    let numeric = labels.last()?.bytes().all(|b| b.is_ascii_digit());
    (ok && !numeric).then(|| s.to_ascii_lowercase())
}

/// Points one server puts on the ring. Ketama uses 160; measured over
/// 3 to 16 servers and 100 000 keys, 160 leaves one server up to 16 % off
/// its fair share and 512 keeps every server within 9 %, for a ring that
/// is still only 4 KiB a server and built in microseconds.
pub(crate) const POINTS: u32 = 512;

/// Where `bytes` land on the ring: MurmurHash3's 32-bit x86 variant with
/// seed 0, from the `murmur3` crate.
///
/// Unkeyed by necessity: every client of a cluster, Rust or TypeScript, has
/// to place a key on the same server without sharing a secret. A caller who
/// picks keys can therefore aim them all at one server, as with memcached's
/// client-side hashing; it cannot do worse than fill that server's budget.
pub(crate) fn hash(bytes: &[u8]) -> u32 {
    murmur3::murmur3_32_of_slice(bytes, 0)
}

/// The servers of a cluster as points on a circle. Built once, read by
/// every call.
pub(crate) struct Ring {
    /// `(hash, server index)`, sorted by hash and free of duplicates.
    points: Box<[(u32, u32)]>,
}

impl Ring {
    /// The ring `names` describe; `names` must not be empty and must have
    /// no duplicates, which [`Cluster`](crate::Cluster) checks.
    pub(crate) fn new(names: &[impl AsRef<str>]) -> Self {
        let mut points = Vec::with_capacity(names.len() * POINTS as usize);
        let mut point = Vec::new();
        for (i, name) in names.iter().enumerate() {
            for p in 0..POINTS {
                point.clear();
                point.extend_from_slice(name.as_ref().as_bytes());
                write!(point, "#{p}").expect("a Vec never fails to write");
                points.push((hash(&point), i as u32));
            }
        }
        points.sort_unstable_by(|a, b| {
            a.0.cmp(&b.0).then_with(|| {
                let name = |p: &(u32, u32)| names[p.1 as usize].as_ref().as_bytes();
                name(a).cmp(name(b))
            })
        });
        points.dedup_by_key(|p| p.0);
        Self {
            points: points.into_boxed_slice(),
        }
    }

    /// The server `key` belongs to: the first one clockwise from the key's
    /// own hash that `live` accepts. With every server refused (the whole
    /// cluster down), the key's own server, since trying it is what finds
    /// out it is back.
    pub(crate) fn locate(&self, key: &[u8], live: impl Fn(usize) -> bool) -> usize {
        let n = self.points.len();
        let h = hash(key);
        let start = self.points.partition_point(|p| p.0 < h) % n;
        for i in 0..n {
            let node = self.points[(start + i) % n].1 as usize;
            if live(node) {
                return node;
            }
        }
        self.points[start].1 as usize
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(n: usize) -> Vec<String> {
        (0..n).map(|i| format!("10.0.0.{i}:4433")).collect()
    }

    /// MurmurHash3's published vectors, so the ring is anchored to the
    /// real function and not just to the crate; the four inputs of 1 to 4
    /// bytes cover every tail length.
    #[test]
    fn the_hash_matches_murmur3s_test_vectors() {
        assert_eq!(hash(b""), 0);
        assert_eq!(hash(b"a"), 0x3c25_69b2);
        assert_eq!(hash(b"ab"), 0x9bbf_d75f);
        assert_eq!(hash(b"abc"), 0xb3dd_93fa);
        assert_eq!(hash(b"abcd"), 0x43ed_676a);
        assert_eq!(hash(b"Hello, world!"), 0xc036_3e43);
    }

    #[test]
    fn every_server_gets_its_points() {
        let ring = Ring::new(&names(4));
        assert_eq!(ring.points.len(), 4 * POINTS as usize, "no collisions here");
        let mut sorted = ring.points.clone();
        sorted.sort_unstable_by_key(|p| p.0);
        assert_eq!(sorted, ring.points, "sorted by hash");
        for i in 0..4 {
            assert_eq!(
                ring.points.iter().filter(|p| p.1 == i).count(),
                POINTS as usize
            );
        }
    }

    #[test]
    fn the_order_servers_are_listed_in_does_not_matter() {
        let forward = names(5);
        let backward: Vec<String> = forward.iter().rev().cloned().collect();
        let (a, b) = (Ring::new(&forward), Ring::new(&backward));
        for i in 0..2000u32 {
            let key = format!("key:{i}");
            let (x, y) = (
                a.locate(key.as_bytes(), |_| true),
                b.locate(key.as_bytes(), |_| true),
            );
            assert_eq!(forward[x], backward[y], "{key}");
        }
    }

    #[test]
    fn keys_are_spread_evenly() {
        const NODES: usize = 8;
        const KEYS: u32 = 100_000;
        let ring = Ring::new(&names(NODES));
        let mut counts = [0u32; NODES];
        for i in 0..KEYS {
            counts[ring.locate(format!("user:{i}").as_bytes(), |_| true)] += 1;
        }
        let fair = KEYS as f64 / NODES as f64;
        for (i, &c) in counts.iter().enumerate() {
            let off = (c as f64 - fair).abs() / fair;
            assert!(
                off < 0.12,
                "server {i} holds {c} of {KEYS} keys, {off:.3} off fair"
            );
        }
    }

    #[test]
    fn losing_a_server_moves_only_its_own_keys() {
        let all = names(5);
        let ring = Ring::new(&all);
        let short: Vec<String> = all.iter().filter(|n| *n != &all[2]).cloned().collect();
        let smaller = Ring::new(&short);
        let (mut moved, mut kept) = (0, 0);
        for i in 0..5000u32 {
            let key = format!("key:{i}");
            let (key, dead) = (key.as_bytes(), 2);
            let before = ring.locate(key, |_| true);
            let after = &short[smaller.locate(key, |_| true)];
            if before == dead {
                moved += 1;
            } else {
                assert_eq!(&all[before], after, "{key:?} moved off a live server");
                kept += 1;
            }
            // Skipping the dead server on the full ring is the same as
            // never having had it.
            assert_eq!(&all[ring.locate(key, |i| i != dead)], after);
        }
        assert!(moved > 0 && kept > 0, "{moved} moved, {kept} kept");
    }

    #[test]
    fn a_cluster_that_is_all_down_still_points_at_the_key_owner() {
        let all = names(3);
        let ring = Ring::new(&all);
        for i in 0..100u32 {
            let key = format!("key:{i}");
            let key = key.as_bytes();
            assert_eq!(ring.locate(key, |_| false), ring.locate(key, |_| true));
        }
    }

    /// The names and keys `testdata/ring.tsv` pins, as the fixture lays
    /// them out.
    const FIXTURE: &str = "../../testdata/ring.tsv";

    fn fixture_names() -> Vec<String> {
        [
            "10.0.0.1:4433",
            "10.0.0.2:4433",
            "10.0.0.3:4433",
            "[::1]:4433",
            "cache-a:4433",
            "[2001:DB8:0:0::1]:4433",
            "Cache-B.Example.:04433",
        ]
        .map(String::from)
        .to_vec()
    }

    /// Names given to servers, which are hashed as they are.
    const NAMED: [&str; 3] = ["cache-0", "Cache-1", "кеш 2"];

    /// Server names and what [`canonical`] makes of them (`-`: refused).
    const CANON: &[(&str, &str)] = &[
        ("10.0.0.1:4433", "10.0.0.1:4433"),
        ("0.0.0.0:0", "0.0.0.0:0"),
        ("[::1]:4433", "[::1]:4433"),
        ("[2001:DB8:0:0::1]:4433", "[2001:db8::1]:4433"),
        ("[2001:db8::1]:4433", "[2001:db8::1]:4433"),
        ("[0:0:0:0:0:0:0:1]:4433", "[::1]:4433"),
        ("[::]:1", "[::]:1"),
        ("[001:0db8::0001]:4433", "[1:db8::1]:4433"),
        ("[1:0:0:2:0:0:0:3]:1", "[1:0:0:2::3]:1"),
        ("[1:0:0:2:0:0:3:4]:1", "[1::2:0:0:3:4]:1"),
        ("[1:0:2:3:4:5:6:7]:1", "[1:0:2:3:4:5:6:7]:1"),
        ("[1:2:3:4:5:6:7::]:1", "[1:2:3:4:5:6:7:0]:1"),
        ("[::FFFF:1.2.3.4]:4433", "[::ffff:102:304]:4433"),
        ("[1:2:3:4:5:6:1.2.3.4]:1", "[1:2:3:4:5:6:102:304]:1"),
        ("cache-a:4433", "cache-a:4433"),
        ("Cache-A:4433", "cache-a:4433"),
        ("cache-a.:4433", "cache-a:4433"),
        ("CACHE_B.example.com:04433", "cache_b.example.com:4433"),
        ("localhost:65535", "localhost:65535"),
        ("", "-"),
        ("cache-a", "-"),
        (":4433", "-"),
        ("cache-a:", "-"),
        ("cache-a:65536", "-"),
        ("cache-a:004433", "-"),
        ("cache-a:+1", "-"),
        ("cache-a:http", "-"),
        ("cache a:4433", "-"),
        ("a..b:1", "-"),
        (".a:1", "-"),
        ("a.b..:1", "-"),
        ("foo.123:1", "-"),
        ("ключ:1", "-"),
        ("127.1:4433", "-"),
        ("010.0.0.1:4433", "-"),
        ("1.2.3.256:4433", "-"),
        ("1.2.3.4.5:4433", "-"),
        ("::1:4433", "-"),
        ("2001:db8::1", "-"),
        ("[::1]", "-"),
        ("[::1]4433", "-"),
        ("[cache-a]:4433", "-"),
        ("[::1%eth0]:4433", "-"),
        ("[1::2::3]:1", "-"),
        ("[:::]:1", "-"),
        ("[1:]:1", "-"),
        ("[12345::]:1", "-"),
        ("[1:2:3:4:5:6:7:8:9]:1", "-"),
        ("[1:2:3:4:5:6:7:8::]:1", "-"),
        ("[1:2:3:4:5:6:7::8]:1", "-"),
        ("[1.2.3.4::]:1", "-"),
        ("[::1.2.3]:1", "-"),
        ("[::01.2.3.4]:1", "-"),
    ];

    #[test]
    fn names_are_hashed_in_canonical_form() {
        for (input, want) in CANON {
            let got = canonical(input).unwrap_or_else(|_| "-".into());
            assert_eq!(got, *want, "{input:?}");
            if *want != "-" {
                assert_eq!(canonical(want).unwrap(), *want, "{want:?} is a fixed point");
            }
        }
    }

    fn fixture_body() -> String {
        let written = fixture_names();
        let names: Vec<String> = written.iter().map(|n| canonical(n).unwrap()).collect();
        let ring = Ring::new(&names);
        let down = &names[1];
        let mut out = String::new();
        out += "# The ring both clients must agree on; see crates/client-rs/src/ring.rs.\n";
        out += "# Regenerate with UPDATE_RING_FIXTURE=1 cargo test -p oxicache-client.\n";
        out += &format!("points\t{POINTS}\n");
        // Nodes as written; routes name them in canonical form, which is
        // what is hashed.
        for name in &written {
            out += &format!("node\t{name}\n");
        }
        for (input, want) in CANON {
            out += &format!("canon\t{input}\t{want}\n");
        }
        for input in ["", "a", "foobar", "user:1", "10.0.0.1:4433#0", "ключ"] {
            out += &format!("hash\t{input}\t{}\n", hash(input.as_bytes()));
        }
        for i in 0..24u32 {
            let key = format!("user:{i}");
            out += &format!(
                "route\t{key}\t{}\n",
                names[ring.locate(key.as_bytes(), |_| true)]
            );
        }
        out += &format!("down\t{down}\n");
        for i in 0..24u32 {
            let key = format!("user:{i}");
            let at = ring.locate(key.as_bytes(), |i| &names[i] != down);
            out += &format!("route-down\t{key}\t{}\n", names[at]);
        }
        // Another ring, of servers with names of their own.
        for name in NAMED {
            out += &format!("named\t{name}\n");
        }
        let ring = Ring::new(&NAMED);
        for i in 0..24u32 {
            let key = format!("user:{i}");
            let at = ring.locate(key.as_bytes(), |_| true);
            out += &format!("route-named\t{key}\t{}\n", NAMED[at]);
        }
        out
    }

    /// The TypeScript client is tested against the same fixture, so a change
    /// in where keys land fails here rather than as two clients disagreeing
    /// in production.
    #[test]
    fn the_fixture_is_what_this_ring_does() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(FIXTURE);
        let body = fixture_body();
        if std::env::var_os("UPDATE_RING_FIXTURE").is_some() {
            std::fs::write(&path, &body).unwrap();
            return;
        }
        let want = std::fs::read_to_string(&path).unwrap();
        assert_eq!(want, body, "the ring moved; keys would move with it");
    }

    /// Two names whose point sets collide: `10.0.0.14:4433#494` and
    /// `10.0.0.3:4433#186` both hash to 21 872 133. The lower name keeps the
    /// point, so the ring is the same either way round.
    #[test]
    fn colliding_points_keep_the_lower_name() {
        let (low, high) = ("10.0.0.14:4433", "10.0.0.3:4433");
        assert_eq!(hash(format!("{low}#494").as_bytes()), 21_872_133);
        assert_eq!(hash(format!("{high}#186").as_bytes()), 21_872_133);
        let names = [low.to_string(), high.to_string()];
        let reversed = [high.to_string(), low.to_string()];
        let (a, b) = (Ring::new(&names), Ring::new(&reversed));
        assert_eq!(a.points.len(), 2 * POINTS as usize - 1, "one point dropped");
        assert_eq!(b.points.len(), a.points.len());
        let at = a.points.partition_point(|p| p.0 < 21_872_133);
        assert_eq!(names[a.points[at].1 as usize], low);
        assert_eq!(reversed[b.points[at].1 as usize], low);
        for i in 0..2000u32 {
            let key = format!("key:{i}");
            let (x, y) = (
                a.locate(key.as_bytes(), |_| true),
                b.locate(key.as_bytes(), |_| true),
            );
            assert_eq!(names[x], reversed[y], "{key}");
        }
    }

    #[test]
    fn one_server_owns_everything() {
        let ring = Ring::new(&names(1));
        assert_eq!(ring.locate(b"anything", |_| true), 0);
        assert_eq!(ring.locate(b"anything", |_| false), 0);
    }
}
