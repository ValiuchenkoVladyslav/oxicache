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
//!
//! Each request also carries the trace's clock, in seconds, and for a write
//! the TTL it was given, in seconds (0 for none): Twitter's `timestamp` and
//! `TTL`, Meta's `op_time` and `ttl` (where a release has them; both are
//! seconds, `op_time` spanning about 86,400 a day), Wikimedia's
//! `relative_unix`, which has no TTLs.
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
    /// When it was made, in the trace's seconds (0 where it has no clock).
    pub time: u64,
    /// A write's TTL in seconds; 0 for none, and for every other request.
    pub ttl: u64,
}

impl<'a> Req<'a> {
    fn one(kind: Kind, key: &'a str, vsize: usize) -> Self {
        Self {
            kind,
            key: Cow::Borrowed(key),
            vsize,
            count: 1,
            prod_hits: None,
            time: 0,
            ttl: 0,
        }
    }
}

pub enum Format {
    Twitter,
    Meta(MetaCols),
    Wiki {
        key: usize,
        size: usize,
        time: Option<usize>,
    },
}

/// Where a Meta release keeps each column.
pub struct MetaCols {
    key: usize,
    op: usize,
    size: usize,
    op_count: usize,
    key_size: usize,
    cache_hits: Option<usize>,
    op_time: Option<usize>,
    ttl: Option<usize>,
}

impl Format {
    pub const NAMES: [&str; 3] = ["twitter", "meta", "wiki"];

    /// The format called `name` (`trace` is `twitter`); for the formats with
    /// a header, `first` is that header. `Err` says what is wrong.
    pub fn open(name: &str, first: &str) -> Result<Self, String> {
        let col = |sep: char, want: &str| {
            first
                .trim_end()
                .split(sep)
                .position(|c| c == want)
                .ok_or_else(|| format!("{name}: no column `{want}` in the header `{first}`"))
        };
        Ok(match name {
            "twitter" | "trace" => Format::Twitter,
            "meta" => Format::Meta(MetaCols {
                key: col(',', "key")?,
                op: col(',', "op")?,
                size: col(',', "size")?,
                op_count: col(',', "op_count")?,
                key_size: col(',', "key_size")?,
                cache_hits: col(',', "cache_hits").ok(),
                op_time: col(',', "op_time").ok(),
                ttl: col(',', "ttl").ok(),
            }),
            "wiki" => Format::Wiki {
                key: first
                    .split('\t')
                    .position(|c| c.starts_with("hashed_"))
                    .ok_or_else(|| format!("wiki: no `hashed_*` column in `{first}`"))?,
                size: col('\t', "response_size")?,
                time: col('\t', "relative_unix").ok(),
            },
            other => return Err(format!("unknown trace format {other}")),
        })
    }

    pub fn name(&self) -> &'static str {
        match self {
            Format::Twitter => "twitter",
            Format::Meta(_) => "meta",
            Format::Wiki { .. } => "wiki",
        }
    }

    /// Whether the first line is a header, not a request.
    pub fn has_header(&self) -> bool {
        !matches!(self, Format::Twitter)
    }

    /// The requests of one line; `None` for a line that is skipped.
    pub fn parse<'a>(&self, line: &'a str) -> Option<Req<'a>> {
        let req = match self {
            Format::Twitter => twitter(line)?,
            Format::Meta(c) => meta(c, line)?,
            Format::Wiki { key, size, time } => {
                let f = fields::<8>(line.trim_end(), '\t')?;
                let mut r = Req::one(Kind::Get, f.get(*key)?, f.get(*size)?.parse().ok()?);
                if let Some(t) = time {
                    r.time = f.get(*t)?.trim().parse().ok()?;
                }
                r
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
    let (ts, rest) = line.split_once(',')?;
    let mut it = rest.rsplitn(6, ',');
    let ttl: u64 = it.next()?.trim().parse().ok()?;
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
    Some(Req {
        time: ts.trim().parse().ok()?,
        ttl: if kind == Kind::Set { ttl } else { 0 },
        ..Req::one(kind, key, vsize)
    })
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
    let num = |col: Option<usize>| -> Option<u64> {
        match col {
            Some(i) => f.get(i)?.parse().ok(),
            None => Some(0),
        }
    };
    Some(Req {
        kind,
        key,
        vsize: f.get(c.size)?.parse().ok()?,
        count,
        prod_hits,
        time: num(c.op_time)?,
        ttl: if kind == Kind::Set { num(c.ttl)? } else { 0 },
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use Kind::*;

    #[test]
    fn twitter_and_meta_carry_time_and_ttl() {
        let r = Format::Twitter.parse("17,a,1,9,2,set,3600").unwrap();
        assert_eq!((r.time, r.ttl), (17, 3600));
        let r = Format::Twitter.parse("18,a,1,9,2,get,0").unwrap();
        assert_eq!((r.time, r.ttl), (18, 0));
        let f = Format::open(
            "meta",
            "op_time,key,key_size,op,op_count,size,cache_hits,ttl,usecase,sub_usecase",
        )
        .unwrap();
        let r = f
            .parse("620368076,b8fd93eabf499fb9,12,SET_LEASE,1,81,0,3445,1,2")
            .unwrap();
        assert_eq!((r.time, r.ttl), (620368076, 3445));
        let r = f
            .parse("620368077,b8fd93eabf499fb9,12,GET,1,81,0,0,1,2")
            .unwrap();
        assert_eq!((r.time, r.ttl), (620368077, 0));
        // A release without the columns: no clock, no TTLs.
        let old = Format::open("meta", "key,op,size,op_count,key_size").unwrap();
        let r = old.parse("1665497896,SET,169,1,12").unwrap();
        assert_eq!((r.time, r.ttl), (0, 0));
    }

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
}
