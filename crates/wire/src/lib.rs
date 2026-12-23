//! The wire protocol shared by the server and the clients.
//!
//! Every message is a frame: `u8 tag, u32 len, body[len]`, little-endian.
//! A request's tag is its [`Op`], a response's is its [`Status`]. Bodies:
//!
//! ```text
//! op 1 GET   key                          -> Ok, value | NotFound
//! op 2 SET   u32 klen, key, value         -> Ok | TooLarge
//! op 3 DEL   key                          -> Ok (deleted) | NotFound
//! op 4 AUTH  token                        -> Ok, u64 instance, u32 nlen, name,
//!                                            u32 zlen, zone, version | Unauthorized
//! op 5 PING  (ignored)                    -> Ok
//! op 6 BATCH u32 count, count × (u8 op, u32 len, body)
//!            -> Ok, u32 count, count × (u8 status, u32 len, body)
//! op 7 SETEX u64 ttl_ms, u32 klen, key, value -> Ok | TooLarge
//! op 8 SETXF u64 ttl_ms, u32 early_ms, u32 klen, key, value -> Ok | TooLarge
//! op 9 GETDEL key                         -> Ok, value (deleted) | NotFound
//! op 10 LEASEGET u32 lease_ms, key        -> Ok, value | Lease, u64 token
//!                                            | Retry, u32 wait_ms | NotFound
//! op 11 LEASESET u64 token, u64 ttl_ms, u32 early_ms, u32 klen, key, value
//!                                         -> Ok | NotFound (lease gone) | TooLarge
//! op 12 ADD  u64 ttl_ms, u32 early_ms, u32 klen, key, value
//!                                         -> Ok (stored) | Exists | TooLarge
//! op 13 EXPIRE u64 ttl_ms, key            -> Ok | NotFound
//! op 14 PERSIST key                       -> Ok | NotFound
//! op 15 TTL  key                          -> Ok, u64 ttl_ms | NotFound
//! op 16 TAKE u32 count, count × (u32 capacity, u64 refill_us, u32 klen, key)
//!            -> Ok, u64 retry_us, u32 refused_by, count × u32 remaining
//! op 17 INCR i64 delta, u64 ttl_ms, key   -> Ok, i64 sum | TooLarge
//! op 18 DECR i64 delta, u64 ttl_ms, key   -> Ok, i64 difference | TooLarge
//! ```
//!
//! AUTH is answered with who the server is ([`Identity`]): the name that
//! places its keys on the ring, the zone it keeps a copy for, and which run of
//! the process it is.
//!
//! SETEX is SET with a time to live in milliseconds; 0 is none. SETXF is
//! SETEX with probabilistic early refresh (XFetch) over a window of
//! `early_ms`: near the deadline, reads are now and then answered
//! `NotFound` so that one reader refreshes the key before it expires; a
//! window of 0 makes it SETEX. GETDEL is DEL that answers with the value
//! it removed, read and removed atomically. A batch carries items of
//! any op but AUTH, PING and BATCH (at most [`MAX_ITEMS`]) and
//! answers each exactly as the standalone op would, in order; a malformed
//! envelope is `BadRequest` for the whole frame, a bad item is its own
//! status. Error bodies are UTF-8 messages.
//!
//! LEASEGET is GET with a lease on a miss (memcache leases): the first
//! reader to miss is answered `Lease` and a token, and is expected to
//! recompute the value and store it with LEASESET and that token; readers
//! that miss while the lease is out are answered `Retry` and how long to
//! wait. A write or delete of the key cancels its lease, and a LEASESET
//! whose lease is gone stores nothing and answers `NotFound`.
//!
//! ADD is SETXF that stores only if the key is not cached (a live entry;
//! an expired one counts as absent), answering `Exists` and storing
//! nothing if it is. The look and the store are one hold of the shard's
//! lock, so of several clients racing to ADD one key exactly one stores:
//! the primitive for locks and deduplication.
//!
//! EXPIRE, PERSIST and TTL are memcached's `touch` and `mg <key> t`: EXPIRE
//! gives a cached key's entry a TTL of `ttl_ms` from now (0 for none),
//! PERSIST takes its TTL off, and TTL answers the milliseconds it has left
//! (0 for no expiry; a live entry always has at least 1). The value, the
//! entry's early refresh window and a lease on the key are left alone. An
//! absent or expired key is `NotFound` to all three.
//!
//! TAKE takes a token from each of up to [`MAX_BUCKETS`] rate limit buckets
//! (GCRA), or from none if one of them is empty: `retry_us` is 0 if it did,
//! and otherwise how long until each has one, `refused_by` being the place
//! of the bucket that takes longest. `remaining` is what each has left. Not
//! allowed in a batch.
//!
//! INCR adds `delta` to the MessagePack integer a key holds, 0 if it is
//! absent, and answers the sum. `ttl_ms` (0 for none) is only for the entry
//! it makes for an absent key; one that is there keeps its TTL. A value that
//! is not an integer, or a sum past `i64`, is `BadRequest` and changes
//! nothing. DECR is INCR that subtracts.

use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};

pub mod io;

/// Bytes in a frame header: tag plus length.
pub const HEADER_LEN: usize = 5;

/// Request tags.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Op {
    Get = 1,
    Set = 2,
    Del = 3,
    Auth = 4,
    Ping = 5,
    Batch = 6,
    /// SET with a time to live.
    SetEx = 7,
    /// SETEX with probabilistic early refresh.
    SetXf = 8,
    /// DEL that answers with the value it removed.
    GetDel = 9,
    /// GET that leases the key to the first reader that misses it.
    LeaseGet = 10,
    /// SETXF that stores only while the lease it names is out.
    LeaseSet = 11,
    /// SETXF that stores only if the key is not cached.
    Add = 12,
    /// Change a cached key's TTL, keeping its value.
    Expire = 13,
    /// Take a cached key's TTL off.
    Persist = 14,
    /// The time a cached key has left.
    Ttl = 15,
    /// Take a token from each of some rate limit buckets, or from none.
    Take = 16,
    /// Add to the integer a key holds.
    Incr = 17,
    /// Subtract from the integer a key holds.
    Decr = 18,
}

impl Op {
    pub fn from_u8(b: u8) -> Option<Self> {
        Some(match b {
            1 => Self::Get,
            2 => Self::Set,
            3 => Self::Del,
            4 => Self::Auth,
            5 => Self::Ping,
            6 => Self::Batch,
            7 => Self::SetEx,
            8 => Self::SetXf,
            9 => Self::GetDel,
            10 => Self::LeaseGet,
            11 => Self::LeaseSet,
            12 => Self::Add,
            13 => Self::Expire,
            14 => Self::Persist,
            15 => Self::Ttl,
            16 => Self::Take,
            17 => Self::Incr,
            18 => Self::Decr,
            _ => return None,
        })
    }
}

/// Response tags. `Ok`, `NotFound`, `Lease`, `Retry` and `Exists` are
/// answers, the rest are refusals whose body is a message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Status {
    Ok = 0,
    BadRequest = 1,
    UnknownOp = 2,
    TooLarge = 3,
    Unauthorized = 4,
    NotFound = 5,
    /// A LEASEGET missed and won the lease: the body is its `u64` token.
    Lease = 6,
    /// A LEASEGET missed while another reader holds the lease: the body is
    /// a `u32` count of milliseconds to wait before asking again.
    Retry = 7,
    /// An ADD found the key cached and stored nothing; the body is empty.
    Exists = 8,
}

impl Status {
    /// Whether this is an answer rather than a refusal.
    pub fn is_answer(self) -> bool {
        matches!(
            self,
            Self::Ok | Self::NotFound | Self::Lease | Self::Retry | Self::Exists
        )
    }

    pub fn from_u8(b: u8) -> Option<Self> {
        Some(match b {
            0 => Self::Ok,
            1 => Self::BadRequest,
            2 => Self::UnknownOp,
            3 => Self::TooLarge,
            4 => Self::Unauthorized,
            5 => Self::NotFound,
            6 => Self::Lease,
            7 => Self::Retry,
            8 => Self::Exists,
            _ => return None,
        })
    }
}

#[inline]
pub fn encode_header(tag: u8, len: usize) -> [u8; HEADER_LEN] {
    debug_assert!(
        len <= u32::MAX as usize,
        "frame body length must fit in u32"
    );
    let mut h = [0u8; HEADER_LEN];
    h[0] = tag;
    h[1..].copy_from_slice(&(len as u32).to_le_bytes());
    h
}

#[inline]
pub fn decode_header(h: &[u8; HEADER_LEN]) -> (u8, usize) {
    (h[0], u32::from_le_bytes([h[1], h[2], h[3], h[4]]) as usize)
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum DecodeError {
    #[error("unexpected end of frame: needed {needed} more bytes")]
    Truncated { needed: usize },
    #[error("trailing {0} bytes after frame")]
    Trailing(usize),
    #[error("{0} items in one batch exceeds the limit of {MAX_ITEMS}")]
    TooMany(usize),
    #[error("{0} buckets: a take is from 1 to {MAX_BUCKETS}")]
    Buckets(usize),
    #[error("the server does not say who it is")]
    Anonymous,
}

type Result<T> = std::result::Result<T, DecodeError>;

const U32: usize = 4;
const U64: usize = 8;

/// Largest frame body either side accepts.
pub const MAX_FRAME: usize = 64 << 20;
/// Most items in one batch.
pub const MAX_ITEMS: usize = 1 << 16;
/// Most buckets in one TAKE.
pub const MAX_BUCKETS: usize = 16;
/// How long a client waits without a write before it pings the server.
pub const KEEPALIVE: Duration = Duration::from_secs(100);

/// The longest name or zone, in bytes.
pub const MAX_LABEL: usize = 255;

/// Whether `s` can be a server's name or zone: 1 to [`MAX_LABEL`] ASCII
/// letters, digits, `.`, `_`, `-`, `:` and `/`, which stand in an HTTP header
/// as they are.
pub fn is_label(s: &str) -> bool {
    (1..=MAX_LABEL).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-:/".contains(&b))
}

/// Who a server is, as it tells every client that authenticates.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Identity {
    /// Places the server's keys on its zone's ring; unique in the cluster.
    pub name: Box<str>,
    /// The copy of the keyspace the server holds a part of.
    pub zone: Box<str>,
    /// Drawn at random when the process starts, so that one server at two
    /// addresses can be told from two servers with one name.
    pub instance: u64,
    /// The server's version, for people to read.
    pub version: Box<str>,
}

impl Identity {
    /// The body AUTH is answered with.
    pub fn encode(&self) -> Bytes {
        let mut out = BytesMut::new();
        out.put_u64_le(self.instance);
        put_set_key(&mut out, self.name.as_bytes());
        put_set_key(&mut out, self.zone.as_bytes());
        out.put_slice(self.version.as_bytes());
        out.freeze()
    }

    /// Read what [`encode`](Self::encode) wrote. A server from before there
    /// were names answers AUTH with an empty body, which is
    /// [`DecodeError::Anonymous`], as is a name or zone that is not one.
    pub fn decode(body: &[u8]) -> Result<Self> {
        if body.is_empty() {
            return Err(DecodeError::Anonymous);
        }
        let label = |b: &[u8]| match std::str::from_utf8(b) {
            Ok(s) if is_label(s) => Ok(Box::from(s)),
            _ => Err(DecodeError::Anonymous),
        };
        let (instance, rest) = split_u64(body)?;
        let (name, rest) = set_body(rest)?;
        let (zone, version) = set_body(rest)?;
        Ok(Self {
            name: label(name)?,
            zone: label(zone)?,
            instance,
            version: String::from_utf8_lossy(version).into(),
        })
    }
}

#[inline]
fn split_count(body: &[u8]) -> Result<(usize, &[u8])> {
    let Some((n, rest)) = body.split_first_chunk::<U32>() else {
        return Err(DecodeError::Truncated {
            needed: U32 - body.len(),
        });
    };
    Ok((u32::from_le_bytes(*n) as usize, rest))
}

#[inline]
fn split_u64(body: &[u8]) -> Result<(u64, &[u8])> {
    let Some((n, rest)) = body.split_first_chunk::<U64>() else {
        return Err(DecodeError::Truncated {
            needed: U64 - body.len(),
        });
    };
    Ok((u64::from_le_bytes(*n), rest))
}

/// Check that nothing is left of a body.
#[inline]
fn ended(rest: &[u8]) -> Result<()> {
    match rest.len() {
        0 => Ok(()),
        n => Err(DecodeError::Trailing(n)),
    }
}

#[inline]
fn split_len(b: &[u8], len: usize) -> Result<(&[u8], &[u8])> {
    if b.len() < len {
        return Err(DecodeError::Truncated {
            needed: len - b.len(),
        });
    }
    Ok(b.split_at(len))
}

/// Size of a SET body for `key` and `value`.
#[inline]
pub fn set_size(key: &[u8], value: &[u8]) -> usize {
    U32 + key.len() + value.len()
}

/// Append a SET body to `out`.
#[inline]
pub fn put_set(out: &mut BytesMut, key: &[u8], value: &[u8]) {
    put_set_key(out, key);
    out.put_slice(value);
}

/// Append the `u32 klen, key` prefix of a SET body; the value follows it.
#[inline]
pub fn put_set_key(out: &mut BytesMut, key: &[u8]) {
    out.put_u32_le(key.len() as u32);
    out.put_slice(key);
}

/// A SET body.
pub fn encode_set(key: &[u8], value: &[u8]) -> Bytes {
    let mut out = BytesMut::with_capacity(set_size(key, value));
    put_set(&mut out, key, value);
    out.freeze()
}

/// The key and value of a SET body.
#[inline]
pub fn set_body(body: &[u8]) -> Result<(&[u8], &[u8])> {
    let (klen, rest) = split_count(body)?;
    split_len(rest, klen)
}

/// Size of a SETEX body for `key` and `value`.
#[inline]
pub fn set_ex_size(key: &[u8], value: &[u8]) -> usize {
    U64 + set_size(key, value)
}

/// Append the `u64 ttl_ms, u32 klen, key` prefix of a SETEX body; the value
/// follows it.
#[inline]
pub fn put_set_ex_key(out: &mut BytesMut, key: &[u8], ttl_ms: u64) {
    out.put_u64_le(ttl_ms);
    put_set_key(out, key);
}

/// A SETEX body.
pub fn encode_set_ex(key: &[u8], value: &[u8], ttl_ms: u64) -> Bytes {
    let mut out = BytesMut::with_capacity(set_ex_size(key, value));
    put_set_ex_key(&mut out, key, ttl_ms);
    out.put_slice(value);
    out.freeze()
}

/// The TTL in milliseconds, key and value of a SETEX body.
#[inline]
pub fn set_ex_body(body: &[u8]) -> Result<(u64, &[u8], &[u8])> {
    let (ttl, rest) = split_u64(body)?;
    let (key, value) = set_body(rest)?;
    Ok((ttl, key, value))
}

/// Size of a SETXF body for `key` and `value`.
#[inline]
pub fn set_xf_size(key: &[u8], value: &[u8]) -> usize {
    U32 + set_ex_size(key, value)
}

/// Append the `u64 ttl_ms, u32 early_ms, u32 klen, key` prefix of a SETXF
/// body; the value follows it.
#[inline]
pub fn put_set_xf_key(out: &mut BytesMut, key: &[u8], ttl_ms: u64, early_ms: u32) {
    out.put_u64_le(ttl_ms);
    out.put_u32_le(early_ms);
    put_set_key(out, key);
}

/// A SETXF body.
pub fn encode_set_xf(key: &[u8], value: &[u8], ttl_ms: u64, early_ms: u32) -> Bytes {
    let mut out = BytesMut::with_capacity(set_xf_size(key, value));
    put_set_xf_key(&mut out, key, ttl_ms, early_ms);
    out.put_slice(value);
    out.freeze()
}

/// The TTL and early refresh window in milliseconds, key and value of a
/// SETXF body.
#[inline]
pub fn set_xf_body(body: &[u8]) -> Result<(u64, u32, &[u8], &[u8])> {
    let (ttl, rest) = split_u64(body)?;
    let (early, rest) = split_count(rest)?;
    let (key, value) = set_body(rest)?;
    Ok((ttl, early as u32, key, value))
}

/// The key, value, TTL (0 for none) and early refresh window (0 for none)
/// of a SET, SETEX or SETXF body, by its op byte: SETEX if it is
/// [`Op::SetEx`], SETXF if it is [`Op::SetXf`], SET otherwise.
#[inline]
pub fn any_set_body(op: u8, body: &[u8]) -> Result<(&[u8], &[u8], u64, u32)> {
    if op == Op::SetEx as u8 {
        let (ttl, k, v) = set_ex_body(body)?;
        Ok((k, v, ttl, 0))
    } else if op == Op::SetXf as u8 {
        let (ttl, early, k, v) = set_xf_body(body)?;
        Ok((k, v, ttl, early))
    } else {
        let (k, v) = set_body(body)?;
        Ok((k, v, 0, 0))
    }
}

/// A LEASEGET body.
pub fn encode_lease_get(key: &[u8], lease_ms: u32) -> Bytes {
    let mut out = BytesMut::with_capacity(U32 + key.len());
    out.put_u32_le(lease_ms);
    out.put_slice(key);
    out.freeze()
}

/// The lease length in milliseconds and key of a LEASEGET body.
#[inline]
pub fn lease_get_body(body: &[u8]) -> Result<(u32, &[u8])> {
    let (ms, key) = split_count(body)?;
    Ok((ms as u32, key))
}

/// Size of a LEASESET body for `key` and `value`.
#[inline]
pub fn lease_set_size(key: &[u8], value: &[u8]) -> usize {
    U64 + set_xf_size(key, value)
}

/// Append the `u64 token, u64 ttl_ms, u32 early_ms, u32 klen, key` prefix
/// of a LEASESET body; the value follows it.
#[inline]
pub fn put_lease_set_key(out: &mut BytesMut, key: &[u8], token: u64, ttl_ms: u64, early_ms: u32) {
    out.put_u64_le(token);
    put_set_xf_key(out, key, ttl_ms, early_ms);
}

/// A LEASESET body.
pub fn encode_lease_set(key: &[u8], value: &[u8], token: u64, ttl_ms: u64, early_ms: u32) -> Bytes {
    let mut out = BytesMut::with_capacity(lease_set_size(key, value));
    put_lease_set_key(&mut out, key, token, ttl_ms, early_ms);
    out.put_slice(value);
    out.freeze()
}

/// A LEASESET body, parsed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LeaseSet<'a> {
    pub token: u64,
    /// The TTL in milliseconds, 0 for none.
    pub ttl_ms: u64,
    /// The early refresh window in milliseconds, 0 for none.
    pub early_ms: u32,
    pub key: &'a [u8],
    pub value: &'a [u8],
}

/// The token, TTL, early refresh window, key and value of a LEASESET body.
#[inline]
pub fn lease_set_body(body: &[u8]) -> Result<LeaseSet<'_>> {
    let (token, rest) = split_u64(body)?;
    let (ttl_ms, early_ms, key, value) = set_xf_body(rest)?;
    Ok(LeaseSet {
        token,
        ttl_ms,
        early_ms,
        key,
        value,
    })
}

/// A body that is one `u64` and nothing else.
fn exact_u64(body: &[u8]) -> Result<u64> {
    let (n, rest) = split_u64(body)?;
    ended(rest)?;
    Ok(n)
}

/// The token of a `Lease` answer.
#[inline]
pub fn lease_token(body: &[u8]) -> Result<u64> {
    exact_u64(body)
}

/// The wait in milliseconds of a `Retry` answer.
pub fn retry_ms(body: &[u8]) -> Result<u32> {
    let (ms, rest) = split_count(body)?;
    ended(rest)?;
    Ok(ms as u32)
}

/// Append an EXPIRE body: a TTL in milliseconds (0 for none) and the key.
#[inline]
fn put_expire(out: &mut BytesMut, key: &[u8], ttl_ms: u64) {
    out.put_u64_le(ttl_ms);
    out.put_slice(key);
}

/// An EXPIRE body: a TTL in milliseconds (0 for none) and the key.
pub fn encode_expire(key: &[u8], ttl_ms: u64) -> Bytes {
    let mut out = BytesMut::with_capacity(U64 + key.len());
    put_expire(&mut out, key, ttl_ms);
    out.freeze()
}

/// The TTL in milliseconds (0 for none) and key of an EXPIRE body.
#[inline]
pub fn expire_body(body: &[u8]) -> Result<(u64, &[u8])> {
    split_u64(body)
}

/// The milliseconds left of a TTL answer (a little-endian `u64`, as a
/// LEASE answer's token is), 0 for no expiry.
#[inline]
pub fn ttl_ms(body: &[u8]) -> Result<u64> {
    exact_u64(body)
}

/// Append an INCR or DECR body: what to add or subtract, a TTL in milliseconds for an entry it
/// makes (0 for none), and the key.
#[inline]
fn put_incr(out: &mut BytesMut, key: &[u8], delta: i64, ttl_ms: u64) {
    out.put_i64_le(delta);
    out.put_u64_le(ttl_ms);
    out.put_slice(key);
}

/// An INCR or DECR body: what to add or subtract, a TTL in milliseconds for an entry it makes
/// (0 for none), and the key.
pub fn encode_incr(key: &[u8], delta: i64, ttl_ms: u64) -> Bytes {
    let mut out = BytesMut::with_capacity(2 * U64 + key.len());
    put_incr(&mut out, key, delta, ttl_ms);
    out.freeze()
}

/// The delta, TTL in milliseconds (0 for none) and key of an INCR or DECR body.
pub fn incr_body(body: &[u8]) -> Result<(i64, u64, &[u8])> {
    let (delta, rest) = split_u64(body)?;
    let (ttl_ms, key) = split_u64(rest)?;
    Ok((delta as i64, ttl_ms, key))
}

/// The integer an INCR or DECR answers.
pub fn incr_value(body: &[u8]) -> Result<i64> {
    exact_u64(body).map(|n| n as i64)
}

/// A rate limit bucket of a TAKE body.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Bucket<'a> {
    pub key: &'a [u8],
    /// The most tokens it holds.
    pub capacity: u32,
    /// Microseconds until it gets one token back.
    pub refill_us: u64,
}

/// A TAKE body. The server refuses other than 1 to [`MAX_BUCKETS`] buckets.
pub fn encode_take<'a>(buckets: impl IntoIterator<Item = Bucket<'a>, IntoIter: Clone>) -> Bytes {
    let buckets = buckets.into_iter();
    let size = |b: Bucket| U32 + U64 + U32 + b.key.len();
    let mut out = BytesMut::with_capacity(U32 + buckets.clone().map(size).sum::<usize>());
    out.put_u32_le(buckets.clone().count() as u32);
    for b in buckets {
        out.put_u32_le(b.capacity);
        out.put_u64_le(b.refill_us);
        put_set_key(&mut out, b.key);
    }
    out.freeze()
}

/// The buckets of a TAKE body: the first `n` of the array.
pub fn take_body(body: &[u8]) -> Result<([Bucket<'_>; MAX_BUCKETS], usize)> {
    let (n, mut rest) = split_count(body)?;
    if !(1..=MAX_BUCKETS).contains(&n) {
        return Err(DecodeError::Buckets(n));
    }
    let mut buckets = [Bucket::default(); MAX_BUCKETS];
    for b in &mut buckets[..n] {
        let (capacity, r) = split_count(rest)?;
        let (refill_us, r) = split_u64(r)?;
        let (klen, r) = split_count(r)?;
        let (key, r) = split_len(r, klen)?;
        *b = Bucket {
            key,
            capacity: capacity as u32,
            refill_us,
        };
        rest = r;
    }
    ended(rest)?;
    Ok((buckets, n))
}

/// A TAKE's answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TakeReply {
    /// Microseconds until every bucket has a token; 0 if one was taken from
    /// each.
    pub retry_us: u64,
    /// The bucket that takes longest to have one, if refused.
    pub refused_by: u32,
    /// The tokens each bucket has left.
    pub remaining: Vec<u32>,
}

/// Bytes of the answer to a TAKE of `n` buckets.
pub const fn take_reply_size(n: usize) -> usize {
    U64 + U32 + n * U32
}

/// The answer to a TAKE of `n` buckets.
pub fn take_reply(body: &[u8], n: usize) -> Result<TakeReply> {
    let (retry_us, rest) = split_u64(body)?;
    let (refused_by, rest) = split_count(rest)?;
    let (remaining, rest) = split_len(rest, n * U32)?;
    ended(rest)?;
    // It indexes the caller's buckets.
    if refused_by >= n {
        return Err(DecodeError::Buckets(refused_by));
    }
    let (remaining, _) = remaining.as_chunks::<U32>();
    Ok(TakeReply {
        retry_us,
        refused_by: refused_by as u32,
        remaining: remaining.iter().map(|b| u32::from_le_bytes(*b)).collect(),
    })
}

/// The key a request of `op` with `body` acts on, for routing it to the
/// server that owns it (a TAKE's first); the whole body for an op that does not parse as
/// carrying one (so that whichever server it lands on refuses it).
pub fn key_of(op: u8, body: &[u8]) -> &[u8] {
    let key = match Op::from_u8(op) {
        Some(Op::Set | Op::SetEx | Op::SetXf) => any_set_body(op, body).map(|(k, ..)| k),
        Some(Op::Add) => set_xf_body(body).map(|(_, _, k, _)| k),
        Some(Op::LeaseGet) => lease_get_body(body).map(|(_, k)| k),
        Some(Op::LeaseSet) => lease_set_body(body).map(|l| l.key),
        Some(Op::Expire) => expire_body(body).map(|(_, k)| k),
        Some(Op::Take) => take_body(body).map(|(b, _)| b[0].key),
        Some(Op::Incr | Op::Decr) => incr_body(body).map(|(.., k)| k),
        _ => Ok(body),
    };
    key.unwrap_or(body)
}

/// Whether `op` is a write that stores a value: SET, SETEX or SETXF.
#[inline(always)]
pub fn is_set(op: u8) -> bool {
    (Op::Set as u8 == op) | (Op::SetEx as u8 == op) | (Op::SetXf as u8 == op)
}

/// Builds a BATCH body: items in the order they are added.
pub struct BatchEncoder {
    out: BytesMut,
    count: usize,
}

impl Default for BatchEncoder {
    fn default() -> Self {
        Self::new()
    }
}

impl BatchEncoder {
    pub fn new() -> Self {
        // Room for a typical batch of small items without regrowing from
        // nothing; callers that know their size use `with_capacity`.
        Self::with_capacity(512)
    }

    /// With room for `bytes` of items before the buffer grows.
    pub fn with_capacity(bytes: usize) -> Self {
        let mut out = BytesMut::with_capacity(U32 + bytes);
        out.put_u32_le(0);
        Self { out, count: 0 }
    }

    /// Items added so far.
    pub fn len(&self) -> usize {
        self.count
    }

    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    #[inline]
    fn item(&mut self, op: Op, len: usize) {
        self.out.put_slice(&encode_header(op as u8, len));
        self.count += 1;
    }

    /// An item whose body is just the key.
    #[inline]
    fn key_item(&mut self, op: Op, key: &[u8]) {
        self.item(op, key.len());
        self.out.put_slice(key);
    }

    pub fn get(&mut self, key: &[u8]) {
        self.key_item(Op::Get, key);
    }

    pub fn set(&mut self, key: &[u8], value: &[u8]) {
        self.item(Op::Set, set_size(key, value));
        put_set(&mut self.out, key, value);
    }

    /// A SET item whose value bytes are produced by `value` straight into
    /// the buffer — no intermediate allocation — under a length patched
    /// afterwards. An error rolls the item back completely.
    pub fn set_with<E>(
        &mut self,
        key: &[u8],
        value: impl FnOnce(&mut BytesMut) -> std::result::Result<(), E>,
    ) -> std::result::Result<(), E> {
        self.set_ex_with(key, None, value)
    }

    /// [`set_with`](Self::set_with) with a TTL: a SETEX item when `ttl_ms`
    /// is `Some`, a SET item when it is `None`.
    pub fn set_ex_with<E>(
        &mut self,
        key: &[u8],
        ttl_ms: Option<u64>,
        value: impl FnOnce(&mut BytesMut) -> std::result::Result<(), E>,
    ) -> std::result::Result<(), E> {
        self.set_xf_with(key, ttl_ms.map(|t| (t, 0)), value)
    }

    /// [`set_ex_with`](Self::set_ex_with) with an early refresh window: a
    /// SETXF item when `ttl` is `Some((ttl_ms, early_ms))` with a window,
    /// a SETEX item when the window is 0, a SET item when it is `None`.
    pub fn set_xf_with<E>(
        &mut self,
        key: &[u8],
        ttl: Option<(u64, u32)>,
        value: impl FnOnce(&mut BytesMut) -> std::result::Result<(), E>,
    ) -> std::result::Result<(), E> {
        self.item_with(value, |out| match ttl {
            Some((ttl, 0)) => {
                put_set_ex_key(out, key, ttl);
                Op::SetEx
            }
            Some((ttl, early)) => {
                put_set_xf_key(out, key, ttl, early);
                Op::SetXf
            }
            None => {
                put_set_key(out, key);
                Op::Set
            }
        })
    }

    /// An item of the op `prefix` answers, whose body is what `prefix` and
    /// then `value` write: the header is patched afterwards, and an error
    /// rolls the item back completely.
    fn item_with<E>(
        &mut self,
        value: impl FnOnce(&mut BytesMut) -> std::result::Result<(), E>,
        prefix: impl FnOnce(&mut BytesMut) -> Op,
    ) -> std::result::Result<(), E> {
        let at = self.out.len();
        self.out.put_slice(&[0; HEADER_LEN]);
        let op = prefix(&mut self.out);
        if let Err(e) = value(&mut self.out) {
            self.out.truncate(at);
            return Err(e);
        }
        let header = encode_header(op as u8, self.out.len() - at - HEADER_LEN);
        self.out[at..at + HEADER_LEN].copy_from_slice(&header);
        self.count += 1;
        Ok(())
    }

    /// An ADD item, with a TTL (0 for none) and early refresh window (0 for
    /// none), whose value bytes are produced by `value` straight into the
    /// buffer as for [`set_with`](Self::set_with). An error rolls the item
    /// back completely.
    pub fn add_with<E>(
        &mut self,
        key: &[u8],
        ttl_ms: u64,
        early_ms: u32,
        value: impl FnOnce(&mut BytesMut) -> std::result::Result<(), E>,
    ) -> std::result::Result<(), E> {
        self.item_with(value, |out| {
            put_set_xf_key(out, key, ttl_ms, early_ms);
            Op::Add
        })
    }

    pub fn del(&mut self, key: &[u8]) {
        self.key_item(Op::Del, key);
    }

    pub fn getdel(&mut self, key: &[u8]) {
        self.key_item(Op::GetDel, key);
    }

    /// An EXPIRE item: a TTL in milliseconds, 0 for none.
    pub fn expire(&mut self, key: &[u8], ttl_ms: u64) {
        self.item(Op::Expire, U64 + key.len());
        put_expire(&mut self.out, key, ttl_ms);
    }

    pub fn persist(&mut self, key: &[u8]) {
        self.key_item(Op::Persist, key);
    }

    pub fn ttl(&mut self, key: &[u8]) {
        self.key_item(Op::Ttl, key);
    }

    /// An INCR item: what to add, and a TTL in milliseconds, 0 for none.
    pub fn incr(&mut self, key: &[u8], delta: i64, ttl_ms: u64) {
        self.item(Op::Incr, 2 * U64 + key.len());
        put_incr(&mut self.out, key, delta, ttl_ms);
    }

    /// A DECR item, as [`incr`](Self::incr).
    pub fn decr(&mut self, key: &[u8], delta: i64, ttl_ms: u64) {
        self.item(Op::Decr, 2 * U64 + key.len());
        put_incr(&mut self.out, key, delta, ttl_ms);
    }

    /// Append an item that is already encoded as `(op, body)`, exactly as
    /// [`frames`] yields it: what a batch being split across servers
    /// re-emits for each of them.
    pub fn push(&mut self, op: u8, body: &[u8]) {
        self.out.put_slice(&encode_header(op, body.len()));
        self.count += 1;
        self.out.put_slice(body);
    }

    /// The body. Panics past [`MAX_ITEMS`]; check [`len`](Self::len) first.
    pub fn finish(mut self) -> Bytes {
        assert!(
            self.count <= MAX_ITEMS,
            "{} items exceed MAX_ITEMS",
            self.count
        );
        self.out[..U32].copy_from_slice(&(self.count as u32).to_le_bytes());
        self.out.freeze()
    }
}

/// The items of a BATCH body, or the replies of a BATCH response: nested
/// frames, validated once up front so iteration cannot fail.
#[derive(Clone, Debug)]
pub struct Frames<'a> {
    rest: &'a [u8],
    left: usize,
}

/// Validate a `u32 count, count × frame` body and iterate its frames as
/// `(tag, body)`.
pub fn frames(body: &[u8]) -> Result<Frames<'_>> {
    let (n, mut rest) = split_count(body)?;
    if n > MAX_ITEMS {
        return Err(DecodeError::TooMany(n));
    }
    for _ in 0..n {
        let (h, r) = split_len(rest, HEADER_LEN)?;
        let (_, len) = decode_header(h.try_into().expect("HEADER_LEN bytes"));
        rest = split_len(r, len)?.1;
    }
    ended(rest)?;
    Ok(Frames {
        rest: &body[U32..],
        left: n,
    })
}

impl<'a> Iterator for Frames<'a> {
    type Item = (u8, &'a [u8]);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.left == 0 {
            return None;
        }
        self.left -= 1;
        // SAFETY: `frames` walked every header and length once already.
        unsafe {
            let h = &*(self.rest.as_ptr() as *const [u8; HEADER_LEN]);
            let (tag, len) = decode_header(h);
            let rest = self.rest.get_unchecked(HEADER_LEN..);
            debug_assert!(rest.len() >= len);
            let (body, rest) = rest.split_at_unchecked(len);
            self.rest = rest;
            Some((tag, body))
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.left, Some(self.left))
    }
}

impl ExactSizeIterator for Frames<'_> {}

/// The replies of a BATCH response as owned `(status, body)` pairs sharing
/// the response's allocation.
pub fn decode_replies(body: Bytes) -> Result<Box<[(u8, Bytes)]>> {
    let base = body.as_ptr() as usize;
    Ok(frames(&body)?
        .map(|(tag, b)| {
            let start = b.as_ptr() as usize - base;
            (tag, body.slice(start..start + b.len()))
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identity_round_trips_and_refuses_what_names_no_one() {
        let id = Identity {
            name: "cache-a-0".into(),
            zone: "eu/1:a".into(),
            instance: u64::MAX - 1,
            version: "0.1.0".into(),
        };
        let body = id.encode();
        assert_eq!(Identity::decode(&body), Ok(id.clone()));
        assert_eq!(Identity::decode(b""), Err(DecodeError::Anonymous));
        for cut in 1..body.len() - id.version.len() {
            assert!(Identity::decode(&body[..cut]).is_err(), "{cut}");
        }
        for bad in ["", "a b", "a;b", "кеш", &"x".repeat(MAX_LABEL + 1)] {
            for id in [
                Identity {
                    name: bad.into(),
                    ..id.clone()
                },
                Identity {
                    zone: bad.into(),
                    ..id.clone()
                },
            ] {
                assert_eq!(
                    Identity::decode(&id.encode()),
                    Err(DecodeError::Anonymous),
                    "{id:?}"
                );
            }
        }
    }

    #[test]
    fn header_roundtrip() {
        let h = encode_header(Op::Batch as u8, 0x01020304);
        assert_eq!(decode_header(&h), (6, 0x01020304));
    }

    #[test]
    fn set_body_roundtrip() {
        let b = encode_set(b"key", b"value bytes");
        assert_eq!(b.len(), set_size(b"key", b"value bytes"));
        assert_eq!(set_body(&b).unwrap(), (&b"key"[..], &b"value bytes"[..]));
        assert_eq!(
            set_body(&encode_set(b"", b"")).unwrap(),
            (&b""[..], &b""[..])
        );
        assert!(matches!(
            set_body(&[1, 0]),
            Err(DecodeError::Truncated { needed: 2 })
        ));
        assert!(matches!(
            set_body(&[9, 0, 0, 0, 1]),
            Err(DecodeError::Truncated { needed: 8 })
        ));
    }

    #[test]
    fn set_ex_body_roundtrip() {
        let b = encode_set_ex(b"key", b"value", 0x0102_0304_0506_0708);
        assert_eq!(b.len(), set_ex_size(b"key", b"value"));
        assert_eq!(&b[..8], &0x0102_0304_0506_0708u64.to_le_bytes());
        assert_eq!(&b[8..], &encode_set(b"key", b"value")[..]);
        assert_eq!(
            set_ex_body(&b).unwrap(),
            (0x0102_0304_0506_0708, &b"key"[..], &b"value"[..])
        );
        assert_eq!(
            any_set_body(Op::SetEx as u8, &b).unwrap(),
            (&b"key"[..], &b"value"[..], 0x0102_0304_0506_0708, 0)
        );
        assert_eq!(
            any_set_body(Op::Set as u8, &encode_set(b"k", b"v")).unwrap(),
            (&b"k"[..], &b"v"[..], 0, 0)
        );
        assert!(matches!(
            set_ex_body(&[1, 2, 3]),
            Err(DecodeError::Truncated { needed: 5 })
        ));
        assert!(matches!(
            set_ex_body(&[0; 10]),
            Err(DecodeError::Truncated { needed: 2 })
        ));
    }

    #[test]
    fn set_xf_body_roundtrip() {
        let b = encode_set_xf(b"key", b"value", 0x0102_0304_0506_0708, 0x0A0B_0C0D);
        assert_eq!(b.len(), set_xf_size(b"key", b"value"));
        assert_eq!(&b[..8], &0x0102_0304_0506_0708u64.to_le_bytes());
        assert_eq!(&b[8..12], &0x0A0B_0C0Du32.to_le_bytes());
        assert_eq!(&b[12..], &encode_set(b"key", b"value")[..]);
        assert_eq!(
            set_xf_body(&b).unwrap(),
            (
                0x0102_0304_0506_0708,
                0x0A0B_0C0D,
                &b"key"[..],
                &b"value"[..]
            )
        );
        assert_eq!(
            any_set_body(Op::SetXf as u8, &b).unwrap(),
            (
                &b"key"[..],
                &b"value"[..],
                0x0102_0304_0506_0708,
                0x0A0B_0C0D
            )
        );
        assert!(matches!(
            set_xf_body(&[0; 10]),
            Err(DecodeError::Truncated { needed: 2 })
        ));
        assert!(matches!(
            set_xf_body(&[0; 13]),
            Err(DecodeError::Truncated { needed: 3 })
        ));
        // Through a batch: a window makes it SETXF, none SETEX.
        let mut enc = BatchEncoder::new();
        enc.set_xf_with(b"a", Some((60_000, 500)), |o| {
            o.put_slice(b"1");
            Ok::<_, ()>(())
        })
        .unwrap();
        enc.set_xf_with(b"b", Some((60_000, 0)), |o| {
            o.put_slice(b"2");
            Ok::<_, ()>(())
        })
        .unwrap();
        let body = enc.finish();
        let items: Vec<_> = frames(&body).unwrap().collect();
        assert_eq!(
            items,
            [
                (Op::SetXf as u8, &encode_set_xf(b"a", b"1", 60_000, 500)[..]),
                (Op::SetEx as u8, &encode_set_ex(b"b", b"2", 60_000)[..]),
            ]
        );
    }

    #[test]
    fn batch_roundtrip() {
        let mut b = BatchEncoder::new();
        assert!(b.is_empty());
        b.get(b"a");
        b.set(b"k", b"v");
        b.set_ex_with(b"t", Some(1500), |out| {
            out.put_slice(b"w");
            Ok::<_, ()>(())
        })
        .unwrap();
        b.del(b"");
        b.getdel(b"g");
        assert_eq!(b.len(), 5);
        let body = b.finish();
        let items: Vec<_> = frames(&body).unwrap().collect();
        assert_eq!(
            items,
            vec![
                (Op::Get as u8, &b"a"[..]),
                (Op::Set as u8, &encode_set(b"k", b"v")[..]),
                (Op::SetEx as u8, &encode_set_ex(b"t", b"w", 1500)[..]),
                (Op::Del as u8, &b""[..]),
                (Op::GetDel as u8, &b"g"[..]),
            ]
        );
        assert_eq!(frames(&BatchEncoder::new().finish()).unwrap().len(), 0);
    }

    #[test]
    fn push_re_emits_a_parsed_item() {
        let mut src = BatchEncoder::new();
        src.get(b"a");
        src.set(b"k", b"v");
        src.del(b"z");
        let body = src.finish();
        let (mut even, mut odd) = (BatchEncoder::new(), BatchEncoder::new());
        for (i, (op, item)) in frames(&body).unwrap().enumerate() {
            if i % 2 == 0 {
                even.push(op, item)
            } else {
                odd.push(op, item)
            }
        }
        assert_eq!((even.len(), odd.len()), (2, 1));
        assert_eq!(
            frames(&even.finish()).unwrap().collect::<Vec<_>>(),
            vec![(Op::Get as u8, &b"a"[..]), (Op::Del as u8, &b"z"[..])]
        );
        assert_eq!(
            frames(&odd.finish()).unwrap().collect::<Vec<_>>(),
            vec![(Op::Set as u8, &encode_set(b"k", b"v")[..])]
        );
    }

    #[test]
    fn set_with_writes_in_place() {
        let mut b = BatchEncoder::new();
        b.get(b"a");
        b.set_with(b"k", |out| {
            out.put_slice(b"value");
            Ok::<_, ()>(())
        })
        .unwrap();
        assert_eq!(b.len(), 2);
        // A failed item leaves no trace.
        assert_eq!(b.set_with(b"bad", |_| Err("no")), Err("no"));
        assert_eq!(b.set_ex_with(b"bad", Some(9), |_| Err("no")), Err("no"));
        assert_eq!(b.len(), 2);
        b.set_ex_with(b"t", Some(250), |out| {
            out.put_slice(b"ttl");
            Ok::<_, ()>(())
        })
        .unwrap();
        b.del(b"z");
        let body = b.finish();
        let items: Vec<_> = frames(&body).unwrap().collect();
        assert_eq!(
            items,
            vec![
                (Op::Get as u8, &b"a"[..]),
                (Op::Set as u8, &encode_set(b"k", b"value")[..]),
                (Op::SetEx as u8, &encode_set_ex(b"t", b"ttl", 250)[..]),
                (Op::Del as u8, &b"z"[..]),
            ]
        );
    }

    #[test]
    fn replies_share_the_buffer() {
        let mut out = BytesMut::new();
        out.put_u32_le(2);
        out.put_slice(&encode_header(Status::Ok as u8, 3));
        out.put_slice(b"abc");
        out.put_slice(&encode_header(Status::NotFound as u8, 0));
        let body = out.freeze();
        let r = decode_replies(body.clone()).unwrap();
        assert_eq!(r.len(), 2);
        assert_eq!(r[0].0, 0);
        assert_eq!(&r[0].1[..], b"abc");
        assert_eq!(r[0].1.as_ptr(), body[9..].as_ptr(), "no copy");
        assert_eq!(r[1], (5, Bytes::new()));
    }

    #[test]
    fn rejects_malformed() {
        assert!(matches!(
            frames(&[1, 0]),
            Err(DecodeError::Truncated { .. })
        ));
        // One item announced, only part of its header present.
        assert!(matches!(
            frames(&[1, 0, 0, 0, 1, 0]),
            Err(DecodeError::Truncated { needed: 3 })
        ));
        // Item claims 100 bytes, has none.
        assert!(matches!(
            frames(&[1, 0, 0, 0, 1, 100, 0, 0, 0]),
            Err(DecodeError::Truncated { needed: 100 })
        ));
        assert!(matches!(
            frames(&[0, 0, 0, 0, 9]),
            Err(DecodeError::Trailing(1))
        ));
        let mut too_many = ((MAX_ITEMS + 1) as u32).to_le_bytes().to_vec();
        too_many.resize(U32 + HEADER_LEN * (MAX_ITEMS + 1), 0);
        assert_eq!(
            frames(&too_many).unwrap_err(),
            DecodeError::TooMany(MAX_ITEMS + 1)
        );
        assert_eq!(
            DecodeError::TooMany(70000).to_string(),
            "70000 items in one batch exceeds the limit of 65536"
        );
    }

    #[test]
    fn take_bodies() {
        let a = Bucket {
            key: b"a",
            capacity: 3,
            refill_us: 1 << 33,
        };
        let empty = Bucket { key: b"", ..a };
        let body = encode_take([a, empty]);
        #[rustfmt::skip]
        assert_eq!(&body[..], [
            2, 0, 0, 0,
            3, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 1, 0, 0, 0, b'a',
            3, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0,
        ]);
        let (buckets, n) = take_body(&body).unwrap();
        assert_eq!(buckets[..n], [a, empty]);
        assert_eq!(Op::from_u8(16), Some(Op::Take));
        assert_eq!(key_of(Op::Take as u8, &body), b"a");
        assert_eq!(key_of(Op::Take as u8, b"junk"), b"junk");
        for cut in 0..body.len() {
            assert!(take_body(&body[..cut]).is_err(), "cut at {cut}");
        }
        let long = [&body[..], b"x"].concat();
        assert_eq!(take_body(&long), Err(DecodeError::Trailing(1)));
        assert!(take_body(&encode_take([a; MAX_BUCKETS])).is_ok());
        for n in [0, MAX_BUCKETS + 1] {
            let body = encode_take(std::iter::repeat_n(a, n));
            assert_eq!(take_body(&body), Err(DecodeError::Buckets(n)));
        }

        #[rustfmt::skip]
        let reply = [7, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 4, 0, 0, 0, 5, 0, 0, 0];
        assert_eq!(reply.len(), take_reply_size(2));
        let want = TakeReply {
            retry_us: 7,
            refused_by: 1,
            remaining: vec![4, 5],
        };
        assert_eq!(take_reply(&reply, 2), Ok(want));
        assert!(take_reply(&reply, 3).is_err());
        assert_eq!(take_reply(&reply, 1), Err(DecodeError::Trailing(4)));
        // A place past the last bucket names none.
        assert_eq!(take_reply(&reply[..16], 1), Err(DecodeError::Buckets(1)));
    }

    #[test]
    fn unknown_status_byte() {
        assert_eq!(Status::from_u8(5), Some(Status::NotFound));
        assert_eq!(Status::from_u8(6), Some(Status::Lease));
        assert_eq!(Status::from_u8(7), Some(Status::Retry));
        assert_eq!(Status::from_u8(8), Some(Status::Exists));
        assert_eq!(Status::from_u8(9), None);
        assert_eq!(Op::from_u8(6), Some(Op::Batch));
        assert_eq!(Op::from_u8(7), Some(Op::SetEx));
        assert_eq!(Op::from_u8(8), Some(Op::SetXf));
        assert_eq!(Op::from_u8(9), Some(Op::GetDel));
        assert_eq!(Op::from_u8(10), Some(Op::LeaseGet));
        assert_eq!(Op::from_u8(11), Some(Op::LeaseSet));
        assert_eq!(Op::from_u8(12), Some(Op::Add));
        assert_eq!(Op::from_u8(13), Some(Op::Expire));
        assert_eq!(Op::from_u8(14), Some(Op::Persist));
        assert_eq!(Op::from_u8(15), Some(Op::Ttl));
        assert_eq!(Op::from_u8(17), Some(Op::Incr));
        assert_eq!(Op::from_u8(18), Some(Op::Decr));
        assert_eq!(Op::from_u8(19), None);
        assert!(is_set(2) && is_set(7) && is_set(8));
        assert!(!is_set(1) && !is_set(3) && !is_set(9) && !is_set(10) && !is_set(11));
        assert!(!is_set(12) && !is_set(13) && !is_set(14) && !is_set(15));
        assert!(Status::Retry.is_answer() && !Status::TooLarge.is_answer());
        assert!(Status::Exists.is_answer());
    }

    #[test]
    fn ttl_items_and_answers() {
        let mut enc = BatchEncoder::new();
        enc.expire(b"k", 30_000);
        enc.persist(b"k");
        enc.ttl(b"k");
        let body = enc.finish();
        let items: Vec<_> = frames(&body).unwrap().collect();
        let expire = encode_expire(b"k", 30_000);
        assert_eq!(
            items,
            [
                (Op::Expire as u8, &expire[..]),
                (Op::Persist as u8, &b"k"[..]),
                (Op::Ttl as u8, &b"k"[..]),
            ]
        );
        assert_eq!(expire_body(&expire), Ok((30_000, &b"k"[..])));
        assert_eq!(expire_body(&expire[..8]), Ok((30_000, &b""[..])));
        assert!(expire_body(&expire[..7]).is_err());
        assert_eq!(key_of(Op::Expire as u8, &expire), b"k");
        assert_eq!(key_of(Op::Expire as u8, &expire[..3]), &expire[..3]);
        assert_eq!(key_of(Op::Persist as u8, b"k"), b"k");
        assert_eq!(key_of(Op::Ttl as u8, b"k"), b"k");
        assert_eq!(ttl_ms(&1_234u64.to_le_bytes()), Ok(1_234));
        assert!(ttl_ms(&[0; 7]).is_err());
        assert_eq!(ttl_ms(&[0; 9]), Err(DecodeError::Trailing(1)));
    }

    #[test]
    fn incr_bodies() {
        let body = encode_incr(b"k", -2, 1 << 33);
        #[rustfmt::skip]
        assert_eq!(&body[..], [
            0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
            0, 0, 0, 0, 2, 0, 0, 0, b'k',
        ]);
        assert_eq!(incr_body(&body), Ok((-2, 1 << 33, &b"k"[..])));
        assert!(incr_body(&body[..15]).is_err());
        assert_eq!(key_of(Op::Incr as u8, &body), b"k");
        assert_eq!(key_of(Op::Decr as u8, &body), b"k");
        assert_eq!(key_of(Op::Incr as u8, b"bad"), b"bad");
        let mut enc = BatchEncoder::new();
        enc.incr(b"k", -2, 1 << 33);
        enc.decr(b"k", -2, 1 << 33);
        let batch = enc.finish();
        let items: Vec<_> = frames(&batch).unwrap().collect();
        assert_eq!(
            items,
            [(Op::Incr as u8, &body[..]), (Op::Decr as u8, &body[..])]
        );
        assert_eq!(incr_value(&(-7i64).to_le_bytes()), Ok(-7));
        assert!(incr_value(&[0; 7]).is_err());
        assert!(incr_value(&[0; 9]).is_err());
    }

    #[test]
    fn add_items_carry_a_setxf_body() {
        let mut enc = BatchEncoder::new();
        enc.add_with(b"lock", 30_000, 0, |o| {
            o.put_slice(b"me");
            Ok::<_, ()>(())
        })
        .unwrap();
        assert_eq!(enc.add_with(b"bad", 1, 0, |_| Err("no")), Err("no"));
        assert_eq!(enc.len(), 1);
        let body = enc.finish();
        let items: Vec<_> = frames(&body).unwrap().collect();
        let want = encode_set_xf(b"lock", b"me", 30_000, 0);
        assert_eq!(items, [(Op::Add as u8, &want[..])]);
        assert_eq!(key_of(Op::Add as u8, &want), b"lock");
        assert_eq!(key_of(Op::Add as u8, &want[..3]), &want[..3]);
    }

    #[test]
    fn lease_bodies_roundtrip() {
        let g = encode_lease_get(b"key", 0x0102_0304);
        assert_eq!(&g[..4], &0x0102_0304u32.to_le_bytes());
        assert_eq!(lease_get_body(&g).unwrap(), (0x0102_0304, &b"key"[..]));
        assert_eq!(key_of(Op::LeaseGet as u8, &g), b"key");
        assert!(matches!(
            lease_get_body(&[1, 2]),
            Err(DecodeError::Truncated { needed: 2 })
        ));
        let b = encode_lease_set(b"key", b"value", 9, 60_000, 500);
        assert_eq!(b.len(), lease_set_size(b"key", b"value"));
        assert_eq!(&b[..8], &9u64.to_le_bytes());
        assert_eq!(&b[8..], &encode_set_xf(b"key", b"value", 60_000, 500)[..]);
        assert_eq!(
            lease_set_body(&b).unwrap(),
            LeaseSet {
                token: 9,
                ttl_ms: 60_000,
                early_ms: 500,
                key: b"key",
                value: b"value",
            }
        );
        assert_eq!(key_of(Op::LeaseSet as u8, &b), b"key");
        assert_eq!(key_of(Op::LeaseSet as u8, &b[..3]), &b[..3]);
        assert_eq!(key_of(Op::Get as u8, b"k"), b"k");
        assert_eq!(key_of(Op::Set as u8, &encode_set(b"k", b"v")), b"k");
        assert_eq!(lease_token(&7u64.to_le_bytes()), Ok(7));
        assert!(lease_token(&[0; 9]).is_err() && lease_token(&[0; 7]).is_err());
        assert_eq!(retry_ms(&3u32.to_le_bytes()), Ok(3));
        assert!(retry_ms(&[0; 5]).is_err());
    }
}
