//! The production trace formats `trace` replays, each turned into the same
//! requests: a GET, SET or DEL of a key with a value size.
//!
//! - `twitter`: Twitter's Twemcache traces
//!   (<https://github.com/twitter/cache-trace>, OSDI '20). CSV with no
//!   header: `timestamp,anonymized key,key size,value size,client id,
//!   operation,TTL`. `get`/`gets` is a GET; `set`, `add`, `replace`, `cas`,
//!   `append` and `prepend` are SETs (their conditions dropped); `delete` is
//!   a DEL; `incr`/`decr` are skipped.
//! - `meta`: Meta's memcache and KV cache traces, as CacheLib publishes them
//!   (`s3://cachelib-workload-sharing/pub/{memcache,kvcache}`). CSV with a
//!   header, which says where the columns are, since the releases order
//!   them differently; each has `key`, `op`, `size`, `op_count` and
//!   `key_size`. A row stands for `op_count` identical requests. `GET` and
//!   `GET_LEASE` are GETs, `SET` and `SET_LEASE` SETs, `DELETE` a DEL. The
//!   key is a hash, padded with `0`s to the recorded `key_size`, as
//!   CacheLib's replayer pads it, so keys take their real room. A GET of size
//!   0 missed in production. The 2024 releases also record `cache_hits`,
//!   how many of the row's requests hit in production.
//! - `wiki`: Wikimedia's CDN traces (2019, `cache-u-*` for images and
//!   `cache-t-*` for pages, from analytics.wikimedia.org). TSV with a header:
//!   `relative_unix, hashed_path_query, [image_type,] response_size,
//!   time_firstbyte`. Every request is a GET of the hashed URL with the
//!   response's size. The hash is 32 bits, so a few objects share a key.
//! - `oracle`: what [`from_oracle`] makes of libCacheSim's binary
//!   `oracleGeneral` traces (`s3://cache-datasets`), which hold many public
//!   traces, Twitter's among them: `object id,size` a line. They record no
//!   operations, so every request is a GET, writes included, and no key, so
//!   the id's decimal digits stand for it and are taken off the size.
//!
//! Keys longer than memcached's 250 bytes, keys with whitespace, and lines
//! that do not parse are skipped (and counted).

use std::borrow::Cow;

/// memcached's key limit; longer keys would be refused by it alone.
const MAX_KEY: usize = 250;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Kind {
    Get,
    Set,
    Del,
}

/// One trace line: `count` requests of the same kind, key and size.
#[derive(PartialEq, Eq, Debug)]
pub struct Req<'a> {
    pub kind: Kind,
    pub key: Cow<'a, str>,
    pub vsize: usize,
    pub count: usize,
    /// How many of the `count` hit in production, where the trace says.
    pub prod_hits: Option<usize>,
}

impl<'a> Req<'a> {
    fn one(kind: Kind, key: &'a str, vsize: usize) -> Self {
        Self {
            kind,
            key: Cow::Borrowed(key),
            vsize,
            count: 1,
            prod_hits: None,
        }
    }
}

pub enum Format {
    Twitter,
    Meta(MetaCols),
    Wiki { key: usize, size: usize },
    Oracle,
}

/// Where a Meta release keeps each column.
pub struct MetaCols {
    key: usize,
    op: usize,
    size: usize,
    op_count: usize,
    key_size: usize,
    cache_hits: Option<usize>,
}

impl Format {
    pub const NAMES: [&str; 4] = ["twitter", "meta", "wiki", "oracle"];

    /// The format called `name`; for the formats with a header, `first` is
    /// that header. `Err` says what is wrong.
    pub fn open(name: &str, first: &str) -> Result<Self, String> {
        let col = |sep: char, want: &str| {
            first
                .trim_end()
                .split(sep)
                .position(|c| c == want)
                .ok_or_else(|| format!("{name}: no column `{want}` in the header `{first}`"))
        };
        Ok(match name {
            "twitter" => Format::Twitter,
            "oracle" => Format::Oracle,
            "meta" => Format::Meta(MetaCols {
                key: col(',', "key")?,
                op: col(',', "op")?,
                size: col(',', "size")?,
                op_count: col(',', "op_count")?,
                key_size: col(',', "key_size")?,
                cache_hits: col(',', "cache_hits").ok(),
            }),
            "wiki" => Format::Wiki {
                key: first
                    .split('\t')
                    .position(|c| c.starts_with("hashed_"))
                    .ok_or_else(|| format!("wiki: no `hashed_*` column in `{first}`"))?,
                size: col('\t', "response_size")?,
            },
            other => return Err(format!("unknown trace format {other}")),
        })
    }

    pub fn name(&self) -> &'static str {
        match self {
            Format::Twitter => "twitter",
            Format::Meta(_) => "meta",
            Format::Wiki { .. } => "wiki",
            Format::Oracle => "oracle",
        }
    }

    /// Whether the first line is a header, not a request.
    pub fn has_header(&self) -> bool {
        !matches!(self, Format::Twitter | Format::Oracle)
    }

    /// The requests of one line; `None` for a line that is skipped.
    pub fn parse<'a>(&self, line: &'a str) -> Option<Req<'a>> {
        let req = match self {
            Format::Twitter => twitter(line)?,
            Format::Meta(c) => meta(c, line)?,
            Format::Oracle => {
                let (id, size) = line.split_once(',')?;
                let size: usize = size.parse().ok()?;
                Req::one(Kind::Get, id, size.saturating_sub(id.len()).max(1))
            }
            Format::Wiki { key, size } => {
                let f = fields::<8>(line.trim_end(), '\t')?;
                Req::one(Kind::Get, f.get(*key)?, f.get(*size)?.parse().ok()?)
            }
        };
        let ok = !req.key.is_empty()
            && req.key.len() <= MAX_KEY
            && !req
                .key
                .bytes()
                .any(|b| b.is_ascii_whitespace() || b.is_ascii_control());
        (ok && req.count > 0).then_some(req)
    }
}

/// The first `N` fields of `line`; `None` if it has more.
fn fields<const N: usize>(line: &str, sep: char) -> Option<Vec<&str>> {
    let f: Vec<&str> = line.splitn(N + 1, sep).collect();
    (f.len() <= N).then_some(f)
}

/// The key is taken from between the first comma and the fifth from the
/// end, so it would survive a comma of its own.
fn twitter(line: &str) -> Option<Req<'_>> {
    let (_ts, rest) = line.split_once(',')?;
    let mut it = rest.rsplitn(6, ',');
    let _ttl = it.next()?;
    let op = it.next()?;
    let _client = it.next()?;
    let vsize: usize = it.next()?.trim().parse().ok()?;
    let _ksize = it.next()?;
    let key = it.next()?;
    let kind = match op {
        "get" | "gets" => Kind::Get,
        "set" | "add" | "replace" | "cas" | "append" | "prepend" => Kind::Set,
        "delete" => Kind::Del,
        _ => return None,
    };
    Some(Req::one(kind, key, vsize))
}

fn meta<'a>(c: &MetaCols, line: &'a str) -> Option<Req<'a>> {
    let f = fields::<16>(line.trim_end(), ',')?;
    let kind = match *f.get(c.op)? {
        "GET" | "GET_LEASE" => Kind::Get,
        "SET" | "SET_LEASE" => Kind::Set,
        "DELETE" => Kind::Del,
        _ => return None,
    };
    let hash = *f.get(c.key)?;
    let ksize: usize = f.get(c.key_size)?.parse().ok()?;
    let key = if ksize > hash.len() {
        let mut k = String::with_capacity(ksize);
        k.push_str(hash);
        k.extend(std::iter::repeat_n('0', ksize - hash.len()));
        Cow::Owned(k)
    } else {
        Cow::Borrowed(hash)
    };
    let count: usize = f.get(c.op_count)?.parse().ok()?;
    let prod_hits = match c.cache_hits {
        Some(i) if kind == Kind::Get => Some(f.get(i)?.parse::<usize>().ok()?.min(count)),
        _ => None,
    };
    Some(Req {
        kind,
        key,
        vsize: f.get(c.size)?.parse().ok()?,
        count,
        prod_hits,
    })
}

/// Turn libCacheSim's `oracleGeneral` on stdin into `oracle` on stdout, the
/// first `limit` requests of it. A record is 24 packed little-endian bytes:
/// `u32 time, u64 object id, u32 size, i64 next access`.
pub fn from_oracle(limit: usize) {
    use std::io::{BufReader, BufWriter, ErrorKind, Read, Write};
    let mut input = BufReader::with_capacity(1 << 20, std::io::stdin().lock());
    let mut out = BufWriter::with_capacity(1 << 20, std::io::stdout().lock());
    let mut rec = [0u8; 24];
    for _ in 0..limit {
        match input.read_exact(&mut rec) {
            Err(e) if e.kind() == ErrorKind::UnexpectedEof => break,
            r => r.expect("reading the trace from stdin"),
        }
        let (id, size) = oracle_record(&rec);
        writeln!(out, "{id},{size}").expect("writing the trace");
    }
    out.flush().expect("writing the trace");
}

fn oracle_record(rec: &[u8; 24]) -> (u64, u32) {
    (
        u64::from_le_bytes(rec[4..12].try_into().expect("8 bytes")),
        u32::from_le_bytes(rec[12..16].try_into().expect("4 bytes")),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use Kind::*;

    fn tw(line: &str) -> Option<(Kind, String, usize)> {
        Format::Twitter
            .parse(line)
            .map(|r| (r.kind, r.key.into_owned(), r.vsize))
    }

    #[test]
    fn parses_twitter() {
        let k = "z44uy84G444444brpd4n44M4444F444=";
        assert_eq!(
            tw(&format!("0,{k},32,311,4,get,0")),
            Some((Get, k.into(), 311))
        );
        assert_eq!(tw("5,a,1,9,2,cas,3600"), Some((Set, "a".into(), 9)));
        assert_eq!(tw("5,a,1,0,2,delete,0"), Some((Del, "a".into(), 0)));
        assert_eq!(tw("5,a,b,1,10,2,set,0"), Some((Set, "a,b".into(), 10)));
        assert_eq!(tw("5,a,1,0,2,incr,0"), None);
        assert_eq!(tw(&format!("5,{},251,1,2,get,0", "k".repeat(251))), None);
        assert_eq!(tw("garbage"), None);
    }

    #[test]
    fn parses_meta_by_its_header() {
        let f = Format::open(
            "meta",
            "op_time,key,key_size,op,op_count,size,cache_hits,ttl,usecase,sub_usecase",
        )
        .unwrap();
        let r = f
            .parse("620368074,a7f8e3aa5fd556de,20,GET_LEASE,3,11,2,0,813174717,813174717")
            .unwrap();
        assert_eq!(r.kind, Get);
        assert_eq!(r.key, "a7f8e3aa5fd556de0000");
        assert_eq!((r.vsize, r.count, r.prod_hits), (11, 3, Some(2)));
        let r = f
            .parse("620368076,b8fd93eabf499fb9,12,SET_LEASE,1,81,0,3445,1,2")
            .unwrap();
        assert_eq!(
            (r.kind, r.key.as_ref(), r.prod_hits),
            (Set, "b8fd93eabf499fb9", None)
        );
        assert_eq!(f.parse("1,a,2,DELETE,1,0,0,0,1,1").unwrap().kind, Del);
        assert!(f.parse("1,a,2,INCR,1,0,0,0,1,1").is_none());
        assert!(
            f.parse("1,a,251,GET,1,0,0,0,1,1").is_none(),
            "padded past 250"
        );
        assert!(f.parse("1,a,2,GET,0,5,0,0,1,1").is_none(), "no requests");

        let old = Format::open("meta", "key,op,size,op_count,key_size").unwrap();
        let r = old.parse("1665497896,GET,169,18,12").unwrap();
        assert_eq!(
            (r.key.as_ref(), r.vsize, r.count),
            ("166549789600", 169, 18)
        );
        assert_eq!(r.prod_hits, None);
        assert!(Format::open("meta", "a,b,c").is_err());
    }

    #[test]
    fn parses_wiki_upload_and_text() {
        let u = Format::open(
            "wiki",
            "relative_unix\thashed_path_query\timage_type\tresponse_size\ttime_firstbyte",
        )
        .unwrap();
        let r = u.parse("0\t-1745563840\tpng\t2994\t1.65E-4\n").unwrap();
        assert_eq!(
            (r.kind, r.key.as_ref(), r.vsize),
            (Get, "-1745563840", 2994)
        );
        let t = Format::open(
            "wiki",
            "relative_unix\thashed_host_path_query\tresponse_size\ttime_firstbyte",
        )
        .unwrap();
        assert_eq!(
            t.parse("0\t868289764\t69334\t1.83E-4").unwrap().vsize,
            69334
        );
        assert!(t.parse("0\t868289764\t-\t1.83E-4").is_none());
        assert!(t.has_header() && !Format::Twitter.has_header());
    }

    #[test]
    fn parses_oracle() {
        let mut rec = [0u8; 24];
        rec[4..12].copy_from_slice(&1234u64.to_le_bytes());
        rec[12..16].copy_from_slice(&300u32.to_le_bytes());
        assert_eq!(oracle_record(&rec), (1234, 300));
        let r = Format::Oracle.parse("1234,300").unwrap();
        assert_eq!((r.kind, r.key.as_ref(), r.vsize), (Get, "1234", 296));
        assert_eq!(Format::Oracle.parse("1234,2").unwrap().vsize, 1);
        assert!(Format::Oracle.parse("1234").is_none());
        assert!(!Format::Oracle.has_header());
    }
}
