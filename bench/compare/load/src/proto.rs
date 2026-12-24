//! The three protocols, each as little work for the generator as the others:
//! requests are appended to a buffer, answers are only measured.

use bytes::{BufMut, BytesMut};
use oxicache_wire::{HEADER_LEN, Op, Status, decode_header, encode_header};

#[derive(Clone, Copy, PartialEq, Eq, Debug, clap::ValueEnum)]
pub enum Proto {
    /// oxicache's own.
    Oxi,
    /// memcached's text protocol: memcached, Pogocache, Pelikan.
    Mc,
    /// RESP2: Valkey, Pogocache.
    Resp,
}

/// What one answer says.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Answer {
    /// Bytes of input it took.
    pub len: usize,
    /// Keys found; 0 for a write.
    pub hits: u32,
    /// A write the server would not do.
    pub refused: bool,
}

/// Why there is no answer to give.
#[derive(PartialEq, Eq, Debug)]
pub enum Stop {
    /// It has not all arrived.
    More,
    /// It is a refusal, or not what was asked for.
    Bad(String),
}

fn decimal(out: &mut BytesMut, n: usize) {
    let mut b = [0u8; 20];
    let mut i = b.len();
    let mut n = n;
    loop {
        i -= 1;
        b[i] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    out.put_slice(&b[i..]);
}

fn bulk(out: &mut BytesMut, b: &[u8]) {
    out.put_u8(b'$');
    decimal(out, b.len());
    out.put_slice(b"\r\n");
    out.put_slice(b);
    out.put_slice(b"\r\n");
}

/// `\r\n`-ended line at the start of `b`, without its end.
fn line(b: &[u8]) -> Result<&[u8], Stop> {
    match b.iter().position(|&c| c == b'\n') {
        Some(n) if n > 0 => Ok(&b[..n - 1]),
        Some(_) => Err(Stop::Bad("an empty line".into())),
        None => Err(Stop::More),
    }
}

fn number(b: &[u8]) -> Result<usize, Stop> {
    if b.is_empty() || !b.iter().all(u8::is_ascii_digit) {
        return Err(bad(b));
    }
    Ok(b.iter().fold(0, |n, c| n * 10 + usize::from(c - b'0')))
}

fn bad(b: &[u8]) -> Stop {
    Stop::Bad(String::from_utf8_lossy(&b[..b.len().min(80)]).into_owned())
}

impl Proto {
    /// What a connection says first, and how many answers it gets.
    pub fn hello(self, out: &mut BytesMut) -> usize {
        if self == Proto::Oxi {
            out.put_slice(&encode_header(Op::Auth as u8, 1));
            out.put_slice(b"t");
            return 1;
        }
        0
    }

    /// A GET, or a multi-get of several keys.
    pub fn get<'a>(self, out: &mut BytesMut, keys: impl ExactSizeIterator<Item = &'a [u8]>) {
        let n = keys.len();
        match self {
            Proto::Oxi => {
                let mut keys = keys;
                if n == 1 {
                    let k = keys.next().expect("one key");
                    out.put_slice(&encode_header(Op::Get as u8, k.len()));
                    out.put_slice(k);
                    return;
                }
                let at = out.len();
                out.put_slice(&[0; HEADER_LEN]);
                out.put_u32_le(n as u32);
                for k in keys {
                    out.put_slice(&encode_header(Op::Get as u8, k.len()));
                    out.put_slice(k);
                }
                let len = out.len() - at - HEADER_LEN;
                out[at..at + HEADER_LEN].copy_from_slice(&encode_header(Op::Batch as u8, len));
            }
            Proto::Mc => {
                out.put_slice(b"get");
                for k in keys {
                    out.put_u8(b' ');
                    out.put_slice(k);
                }
                out.put_slice(b"\r\n");
            }
            Proto::Resp => {
                out.put_u8(b'*');
                decimal(out, n + 1);
                out.put_slice(b"\r\n");
                bulk(out, if n == 1 { b"GET" } else { b"MGET" });
                for k in keys {
                    bulk(out, k);
                }
            }
        }
    }

    /// A SET that expires after `ttl` seconds; 0 is never.
    pub fn set(self, out: &mut BytesMut, key: &[u8], value: &[u8], ttl: u32) {
        match self {
            Proto::Oxi if ttl > 0 => {
                out.put_slice(&encode_header(
                    Op::SetEx as u8,
                    oxicache_wire::set_ex_size(key, value),
                ));
                oxicache_wire::put_set_ex_key(out, key, u64::from(ttl) * 1000);
                out.put_slice(value);
            }
            Proto::Oxi => {
                out.put_slice(&encode_header(
                    Op::Set as u8,
                    oxicache_wire::set_size(key, value),
                ));
                oxicache_wire::put_set(out, key, value);
            }
            Proto::Mc => {
                out.put_slice(b"set ");
                out.put_slice(key);
                out.put_slice(b" 0 ");
                decimal(out, ttl as usize);
                out.put_u8(b' ');
                decimal(out, value.len());
                out.put_slice(b"\r\n");
                out.put_slice(value);
                out.put_slice(b"\r\n");
            }
            Proto::Resp => {
                out.put_slice(if ttl > 0 { b"*5" } else { b"*3" });
                out.put_slice(b"\r\n$3\r\nSET\r\n");
                bulk(out, key);
                bulk(out, value);
                if ttl > 0 {
                    let mut secs = BytesMut::new();
                    decimal(&mut secs, ttl as usize);
                    bulk(out, b"EX");
                    bulk(out, &secs);
                }
            }
        }
    }

    pub fn del(self, out: &mut BytesMut, key: &[u8]) {
        match self {
            Proto::Oxi => {
                out.put_slice(&encode_header(Op::Del as u8, key.len()));
                out.put_slice(key);
            }
            Proto::Mc => {
                out.put_slice(b"delete ");
                out.put_slice(key);
                out.put_slice(b"\r\n");
            }
            Proto::Resp => {
                out.put_slice(b"*2\r\n$3\r\nDEL\r\n");
                bulk(out, key);
            }
        }
    }

    /// The answer at the start of `b`: to a SET if `write`, or else to a GET
    /// of `keys` keys.
    pub fn answer(self, b: &[u8], write: bool, keys: usize) -> Result<Answer, Stop> {
        match self {
            Proto::Oxi => oxi(b, write, keys),
            Proto::Mc if write => written(b, b"STORED", b"SERVER_ERROR"),
            Proto::Mc => mc_get(b),
            Proto::Resp if write => written(b, b"+OK", b"-OOM"),
            Proto::Resp => resp_get(b, keys),
        }
    }

    /// The answer at the start of `b` to a DEL; a hit is a key it removed.
    pub fn deleted(self, b: &[u8]) -> Result<Answer, Stop> {
        let (yes, no): (&[u8], &[u8]) = match self {
            Proto::Oxi => return oxi(b, false, 1),
            Proto::Mc => (b"DELETED", b"NOT_FOUND"),
            Proto::Resp => (b":1", b":0"),
        };
        let l = line(b)?;
        if l != yes && l != no {
            return Err(bad(l));
        }
        Ok(Answer {
            len: l.len() + 2,
            hits: u32::from(l == yes),
            refused: false,
        })
    }

    /// The value in `b`, the whole answer to a GET of one key that hit.
    pub fn value(self, b: &[u8]) -> &[u8] {
        let first = || b.iter().position(|&c| c == b'\n').expect("a line") + 1;
        match self {
            Proto::Oxi => &b[HEADER_LEN..],
            Proto::Mc => &b[first()..b.len() - b"\r\nEND\r\n".len()],
            Proto::Resp => &b[first()..b.len() - b"\r\n".len()],
        }
    }
}

fn written(b: &[u8], yes: &[u8], no: &[u8]) -> Result<Answer, Stop> {
    let l = line(b)?;
    let refused = l.starts_with(no);
    if l != yes && !refused {
        return Err(bad(l));
    }
    Ok(Answer {
        len: l.len() + 2,
        hits: 0,
        refused,
    })
}

fn oxi(b: &[u8], write: bool, keys: usize) -> Result<Answer, Stop> {
    let Some(h) = b.first_chunk::<HEADER_LEN>() else {
        return Err(Stop::More);
    };
    let (status, len) = decode_header(h);
    let len = HEADER_LEN + len;
    if b.len() < len {
        return Err(Stop::More);
    }
    let ok = status == Status::Ok as u8;
    if !ok && (write || status != Status::NotFound as u8) {
        return Err(bad(&b[HEADER_LEN..len]));
    }
    let mut hits = u32::from(ok && !write);
    if keys > 1 && !write {
        hits = 0;
        let mut at = HEADER_LEN + 4;
        while at < len {
            let h = b[at..].first_chunk::<HEADER_LEN>().expect("a whole item");
            let (status, n) = decode_header(h);
            hits += u32::from(status == Status::Ok as u8);
            at += HEADER_LEN + n;
        }
    }
    Ok(Answer {
        len,
        hits,
        refused: false,
    })
}

fn mc_get(b: &[u8]) -> Result<Answer, Stop> {
    let (mut at, mut hits) = (0, 0);
    loop {
        let l = line(&b[at..])?;
        if l == b"END" {
            return Ok(Answer {
                len: at + 5,
                hits,
                refused: false,
            });
        }
        if !l.starts_with(b"VALUE ") {
            return Err(bad(l));
        }
        let size = l.rsplit(|&c| c == b' ').next().expect("a field");
        at += l.len() + 2 + number(size)? + 2;
        if b.len() < at {
            return Err(Stop::More);
        }
        hits += 1;
    }
}

fn resp_get(b: &[u8], keys: usize) -> Result<Answer, Stop> {
    let (mut at, mut hits) = (0, 0);
    if keys > 1 {
        let l = line(b)?;
        if l.first() != Some(&b'*') || number(&l[1..])? != keys {
            return Err(bad(l));
        }
        at = l.len() + 2;
    }
    for _ in 0..keys {
        let l = line(&b[at..])?;
        at += l.len() + 2;
        if l == b"$-1" {
            continue;
        }
        if l.first() != Some(&b'$') {
            return Err(bad(l));
        }
        at += number(&l[1..])? + 2;
        if b.len() < at {
            return Err(Stop::More);
        }
        hits += 1;
    }
    Ok(Answer {
        len: at,
        hits,
        refused: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn whole(p: Proto, b: &[u8], write: bool, keys: usize, hits: u32) {
        let mut more = b.to_vec();
        more.extend_from_slice(b"next");
        let len = b.len();
        assert_eq!(
            p.answer(&more, write, keys),
            Ok(Answer {
                len,
                hits,
                refused: false
            })
        );
        for cut in 0..len {
            assert_eq!(p.answer(&b[..cut], write, keys), Err(Stop::More), "{cut}");
        }
    }

    #[test]
    fn answers() {
        whole(Proto::Mc, b"VALUE a 0 3\r\nx\ny\r\nEND\r\n", false, 1, 1);
        whole(Proto::Mc, b"END\r\n", false, 1, 0);
        whole(Proto::Mc, b"STORED\r\n", true, 1, 0);
        whole(Proto::Resp, b"$3\r\nx\ny\r\n", false, 1, 1);
        whole(Proto::Resp, b"$-1\r\n", false, 1, 0);
        whole(Proto::Resp, b"*2\r\n$-1\r\n$1\r\nx\r\n", false, 2, 1);
        whole(Proto::Resp, b"+OK\r\n", true, 1, 0);
        whole(Proto::Oxi, b"\x00\x01\0\0\0x", false, 1, 1);
        whole(Proto::Oxi, b"\x05\0\0\0\0", false, 1, 0);
        let batch = b"\x00\x0f\0\0\0\x02\0\0\0\x00\x01\0\0\0x\x05\0\0\0\0";
        whole(Proto::Oxi, batch, false, 2, 1);
        for (p, b) in [
            (Proto::Mc, &b"SERVER_ERROR out of memory\r\n"[..]),
            (Proto::Resp, b"-OOM no\r\n"),
        ] {
            assert!(p.answer(b, true, 1).unwrap().refused);
            assert!(matches!(p.answer(b, false, 1), Err(Stop::Bad(_))), "{p:?}");
        }
        for (p, b) in [
            (Proto::Mc, &b"ERROR\r\n"[..]),
            (Proto::Resp, b"-ERR no\r\n"),
            (Proto::Oxi, b"\x03\0\0\0\0"),
        ] {
            assert!(matches!(p.answer(b, true, 1), Err(Stop::Bad(_))), "{p:?}");
            assert!(matches!(p.answer(b, false, 1), Err(Stop::Bad(_))), "{p:?}");
        }
    }

    #[test]
    fn requests() {
        let enc = |p: Proto, keys: &[&[u8]]| {
            let mut b = BytesMut::new();
            p.get(&mut b, keys.iter().copied());
            b.to_vec()
        };
        assert_eq!(enc(Proto::Mc, &[b"a", b"b"]), b"get a b\r\n");
        assert_eq!(enc(Proto::Resp, &[b"a"]), b"*2\r\n$3\r\nGET\r\n$1\r\na\r\n");
        assert_eq!(enc(Proto::Oxi, &[b"a"]), b"\x01\x01\0\0\0a");
        assert_eq!(
            enc(Proto::Oxi, &[b"a", b"b"]),
            b"\x06\x10\0\0\0\x02\0\0\0\x01\x01\0\0\0a\x01\x01\0\0\0b"
        );
        let set = |p: Proto, ttl| {
            let mut b = BytesMut::new();
            p.set(&mut b, b"k", b"0123456789", ttl);
            b.to_vec()
        };
        assert_eq!(set(Proto::Mc, 0), b"set k 0 0 10\r\n0123456789\r\n");
        assert_eq!(set(Proto::Mc, 60), b"set k 0 60 10\r\n0123456789\r\n");
        assert_eq!(
            set(Proto::Resp, 60),
            b"*5\r\n$3\r\nSET\r\n$1\r\nk\r\n$10\r\n0123456789\r\n$2\r\nEX\r\n$2\r\n60\r\n"
        );
        assert_eq!(
            set(Proto::Oxi, 1)[HEADER_LEN..],
            oxicache_wire::encode_set_ex(b"k", b"0123456789", 1000)
        );
        let del = |p: Proto| {
            let mut b = BytesMut::new();
            p.del(&mut b, b"k");
            b.to_vec()
        };
        assert_eq!(del(Proto::Oxi), b"\x03\x01\0\0\0k");
        assert_eq!(del(Proto::Mc), b"delete k\r\n");
        assert_eq!(del(Proto::Resp), b"*2\r\n$3\r\nDEL\r\n$1\r\nk\r\n");
    }

    #[test]
    fn values_and_deletes() {
        let get = |p: Proto, b: &[u8]| {
            let a = p.answer(b, false, 1).unwrap();
            assert_eq!((a.len, a.hits), (b.len(), 1));
            p.value(b).to_vec()
        };
        assert_eq!(get(Proto::Mc, b"VALUE a 0 3\r\nx\ny\r\nEND\r\n"), b"x\ny");
        assert_eq!(get(Proto::Resp, b"$3\r\nx\ny\r\n"), b"x\ny");
        assert_eq!(get(Proto::Oxi, b"\x00\x03\0\0\0x\ny"), b"x\ny");
        for (p, yes, no) in [
            (Proto::Oxi, &b"\0\0\0\0\0"[..], &b"\x05\0\0\0\0"[..]),
            (Proto::Mc, b"DELETED\r\n", b"NOT_FOUND\r\n"),
            (Proto::Resp, b":1\r\n", b":0\r\n"),
        ] {
            assert_eq!(p.deleted(yes).unwrap().hits, 1);
            assert_eq!(p.deleted(no).unwrap().hits, 0);
            assert_eq!(p.deleted(&yes[..yes.len() - 1]), Err(Stop::More));
            assert_eq!(p.deleted(no).unwrap().len, no.len());
        }
        assert!(matches!(Proto::Mc.deleted(b"ERROR\r\n"), Err(Stop::Bad(_))));
    }
}
