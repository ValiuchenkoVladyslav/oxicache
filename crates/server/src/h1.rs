//! The HTTP/1.1 server under [`crate::http`]: `httparse` for the request
//! head, `Content-Length` and chunked request bodies, keep-alive and
//! pipelining. Only what the HTTP front end needs, not a general server:
//! every response has a `content-length` body, nothing streams, and there
//! is no upgrade, no HTTP/2 and no response trailers.
//!
//! Every complete request in the read buffer is answered before one flush,
//! so a pipelining client gets its responses in one write.

use std::io::{self, IoSlice};
use std::time::Duration;

use bytes::{Buf, Bytes, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::watch;
use tokio::time::Instant;

/// Largest request head (and chunked trailer section) accepted.
const MAX_HEAD: usize = 16 << 10;
/// hyper's default, so no client that worked before is refused now.
const MAX_HEADERS: usize = 100;
const READ_CHUNK: usize = 8 << 10;
/// The most read buffer reserved ahead of a body that has not arrived:
/// a `Content-Length` is a claim, not bytes on the wire.
const MAX_RESERVE: usize = 1 << 20;
/// Response bodies at or above this size are written by reference.
const INLINE_BODY: usize = 1024;
const MAX_IOV: usize = 64;
const CONTINUE: &[u8] = b"HTTP/1.1 100 Continue\r\n\r\n";

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Method {
    Get,
    Post,
    Other,
}

/// What the application sees of a request head.
pub struct Head<'a> {
    pub method: Method,
    /// The path without query; for an absolute-form target, its path part.
    pub path: &'a str,
    pub authorization: Option<&'a [u8]>,
}

/// What the application decides from the head alone.
pub enum Verdict {
    /// Read the body, up to `limit` bytes, and pass it to [`App::handle`]
    /// with `ctx`.
    Body { limit: usize, ctx: u8 },
    /// Answer without reading the body.
    Respond(Response),
}

#[derive(Debug)]
pub struct Response {
    pub status: u16,
    pub body: Bytes,
    /// Close the connection after this response.
    pub close: bool,
}

impl Response {
    pub fn new(status: u16, body: impl Into<Bytes>, close: bool) -> Self {
        Self {
            status,
            body: body.into(),
            close,
        }
    }
}

pub trait App {
    fn head(&self, head: &Head<'_>) -> Verdict;
    fn handle(&self, ctx: u8, body: &[u8]) -> Response;
    /// The 413 for a body over `limit`: `claimed` is its `Content-Length`,
    /// `None` for a chunked body. The connection closes after it.
    fn too_large(&self, claimed: Option<usize>, limit: usize) -> Response;
}

#[derive(Clone, Copy)]
enum Framing {
    Length(usize),
    Chunked,
}

/// A request whose head is parsed and whose body is still arriving.
struct Pending {
    ctx: u8,
    limit: usize,
    framing: Framing,
    keep_alive: bool,
    /// `Expect: 100-continue` not yet answered.
    expect_continue: bool,
    /// Chunked only: the body decoded so far, and the bytes left in the
    /// current chunk (`None` before a size line).
    body: BytesMut,
    chunk_left: Option<usize>,
}

/// Queued responses: heads and small bodies copied into `buf`, large bodies
/// queued by reference between them.
struct Out {
    buf: BytesMut,
    pieces: Vec<Bytes>,
}

impl Out {
    fn new() -> Self {
        Self {
            buf: BytesMut::with_capacity(4096),
            pieces: Vec::new(),
        }
    }

    fn is_empty(&self) -> bool {
        self.buf.is_empty() && self.pieces.is_empty()
    }

    fn push(&mut self, res: &Response, keep_alive: bool) {
        let mut n = itoa::Buffer::new();
        self.buf.extend_from_slice(b"HTTP/1.1 ");
        self.buf.extend_from_slice(n.format(res.status).as_bytes());
        self.buf.extend_from_slice(b" ");
        self.buf.extend_from_slice(reason(res.status).as_bytes());
        self.buf.extend_from_slice(b"\r\ncontent-length: ");
        self.buf
            .extend_from_slice(n.format(res.body.len()).as_bytes());
        if !keep_alive {
            self.buf.extend_from_slice(b"\r\nconnection: close");
        }
        self.buf.extend_from_slice(b"\r\n\r\n");
        if res.body.len() >= INLINE_BODY {
            self.pieces.push(self.buf.split().freeze());
            self.pieces.push(res.body.clone());
        } else {
            self.buf.extend_from_slice(&res.body);
        }
    }

    async fn flush<S: AsyncWrite + Unpin>(&mut self, s: &mut S) -> io::Result<()> {
        if !self.pieces.is_empty() {
            if !self.buf.is_empty() {
                self.pieces.push(self.buf.split().freeze());
            }
            let mut first = 0;
            while first < self.pieces.len() {
                let iov: Vec<IoSlice<'_>> = self.pieces[first..]
                    .iter()
                    .take(MAX_IOV)
                    .map(|b| IoSlice::new(b))
                    .collect();
                let mut n = s.write_vectored(&iov).await?;
                if n == 0 {
                    return Err(io::ErrorKind::WriteZero.into());
                }
                while n > 0 {
                    let p = &mut self.pieces[first];
                    if n < p.len() {
                        p.advance(n);
                        break;
                    }
                    n -= p.len();
                    first += 1;
                }
            }
            self.pieces.clear();
        }
        s.write_all(&self.buf).await?;
        self.buf.clear();
        s.flush().await
    }
}

fn reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        400 => "Bad Request",
        401 => "Unauthorized",
        404 => "Not Found",
        405 => "Method Not Allowed",
        413 => "Payload Too Large",
        431 => "Request Header Fields Too Large",
        500 => "Internal Server Error",
        501 => "Not Implemented",
        _ => "",
    }
}

fn bad(status: u16, msg: &'static str) -> Response {
    Response::new(status, Bytes::from_static(msg.as_bytes()), true)
}

/// A non-empty run of ASCII digits; `str::parse` would also take a sign.
fn parse_decimal(v: &[u8]) -> Option<usize> {
    if v.is_empty() || !v.iter().all(u8::is_ascii_digit) {
        return None;
    }
    std::str::from_utf8(v).ok()?.parse().ok()
}

fn parse_hex(v: &[u8]) -> Option<usize> {
    if v.is_empty() || v.len() > 15 || !v.iter().all(u8::is_ascii_hexdigit) {
        return None;
    }
    usize::from_str_radix(std::str::from_utf8(v).ok()?, 16).ok()
}

fn find_crlf(b: &[u8]) -> Option<usize> {
    b.windows(2).position(|w| w == b"\r\n")
}

enum Chunked {
    Need,
    Done,
    TooLarge,
    Bad(Response),
}

/// Decode chunked framing from `buf` into `p.body`.
fn decode_chunked(buf: &mut BytesMut, p: &mut Pending) -> Chunked {
    loop {
        match p.chunk_left {
            // The CRLF that ends a chunk's data.
            Some(0) => {
                if buf.len() < 2 {
                    return Chunked::Need;
                }
                if &buf[..2] != b"\r\n" {
                    return Chunked::Bad(bad(400, "malformed chunk"));
                }
                buf.advance(2);
                p.chunk_left = None;
            }
            Some(n) => {
                if buf.is_empty() {
                    return Chunked::Need;
                }
                let take = n.min(buf.len());
                p.body.extend_from_slice(&buf[..take]);
                buf.advance(take);
                p.chunk_left = Some(n - take);
            }
            None => {
                let Some(eol) = find_crlf(buf) else {
                    if buf.len() > 1024 {
                        return Chunked::Bad(bad(400, "malformed chunk size"));
                    }
                    return Chunked::Need;
                };
                // Chunk extensions (`;name=value`) are allowed and ignored.
                let line = &buf[..eol];
                let digits = line.split(|&c| c == b';').next().unwrap_or_default();
                let Some(size) = parse_hex(digits.trim_ascii_end()) else {
                    return Chunked::Bad(bad(400, "malformed chunk size"));
                };
                if size == 0 {
                    // The last chunk, then trailer lines up to an empty one;
                    // trailers are not read.
                    let mut at = eol + 2;
                    loop {
                        let Some(e) = find_crlf(&buf[at..]) else {
                            if buf.len() > MAX_HEAD {
                                return Chunked::Bad(bad(431, "trailers too large"));
                            }
                            return Chunked::Need;
                        };
                        at += e + 2;
                        if e == 0 {
                            buf.advance(at);
                            return Chunked::Done;
                        }
                    }
                }
                if p.body.len().saturating_add(size) > p.limit {
                    return Chunked::TooLarge;
                }
                buf.advance(eol + 2);
                p.chunk_left = Some(size);
            }
        }
    }
}

enum Parsed {
    Need,
    Ready(Pending),
    /// Answer without a body; keep the connection if the flag says so.
    Answer(Response, bool),
}

fn parse_head<A: App>(buf: &mut BytesMut, app: &A) -> Parsed {
    let mut headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
    let mut req = httparse::Request::new(&mut headers);
    let n = match req.parse(buf) {
        Ok(httparse::Status::Complete(n)) => n,
        Ok(httparse::Status::Partial) if buf.len() > MAX_HEAD => {
            return Parsed::Answer(bad(431, "request head too large"), false);
        }
        Ok(httparse::Status::Partial) => return Parsed::Need,
        Err(httparse::Error::TooManyHeaders) => {
            return Parsed::Answer(bad(431, "too many headers"), false);
        }
        Err(_) => return Parsed::Answer(bad(400, "malformed request"), false),
    };
    if n > MAX_HEAD {
        return Parsed::Answer(bad(431, "request head too large"), false);
    }
    let method = match req.method {
        Some("GET") => Method::Get,
        Some("POST") => Method::Post,
        _ => Method::Other,
    };
    let mut keep_alive = req.version == Some(1);
    let mut length = None;
    let mut chunked = false;
    let mut authorization = None;
    let mut expect_continue = false;
    for h in req.headers.iter() {
        let name = h.name;
        if name.eq_ignore_ascii_case("content-length") {
            match (parse_decimal(h.value.trim_ascii()), length) {
                (None, _) => return Parsed::Answer(bad(400, "malformed content-length"), false),
                (Some(v), Some(l)) if v != l => {
                    return Parsed::Answer(bad(400, "conflicting content-length"), false);
                }
                (v, _) => length = v,
            }
        } else if name.eq_ignore_ascii_case("transfer-encoding") {
            // Only plain `chunked`, once: anything else would need decoding
            // this server does not do, and is a smuggling vector besides.
            if chunked || !h.value.trim_ascii().eq_ignore_ascii_case(b"chunked") {
                return Parsed::Answer(bad(501, "unsupported transfer-encoding"), false);
            }
            chunked = true;
        } else if name.eq_ignore_ascii_case("connection") {
            for t in h.value.split(|&c| c == b',').map(<[u8]>::trim_ascii) {
                if t.eq_ignore_ascii_case(b"close") {
                    keep_alive = false;
                } else if t.eq_ignore_ascii_case(b"keep-alive") && req.version == Some(0) {
                    keep_alive = true;
                }
            }
        } else if name.eq_ignore_ascii_case("authorization") {
            authorization = Some(h.value);
        } else if name.eq_ignore_ascii_case("expect") {
            expect_continue = h.value.trim_ascii().eq_ignore_ascii_case(b"100-continue");
        }
    }
    if chunked && length.is_some() {
        return Parsed::Answer(bad(400, "content-length with chunked"), false);
    }
    let target = req.path.unwrap_or("/");
    // Absolute form (`http://host/path`): the path starts at the first `/`
    // after the authority.
    let path = match target.split_once("://") {
        Some((_, rest)) => rest.find('/').map_or("/", |i| &rest[i..]),
        None => target,
    };
    let path = path.split_once('?').map_or(path, |(p, _)| p);
    let verdict = app.head(&Head {
        method,
        path,
        authorization,
    });
    buf.advance(n);
    let (ctx, limit) = match verdict {
        Verdict::Body { limit, ctx } => (ctx, limit),
        // The body is not read, so the connection is kept only if there is
        // none to skip.
        Verdict::Respond(res) => {
            let ka = keep_alive && !res.close && !chunked && length.unwrap_or(0) == 0;
            return Parsed::Answer(res, ka);
        }
    };
    let framing = match length {
        Some(l) if l > limit => return Parsed::Answer(app.too_large(Some(l), limit), false),
        Some(l) => Framing::Length(l),
        None if chunked => Framing::Chunked,
        None => Framing::Length(0),
    };
    Parsed::Ready(Pending {
        ctx,
        limit,
        framing,
        keep_alive,
        expect_continue,
        body: BytesMut::new(),
        chunk_left: None,
    })
}

/// Serve one connection until the peer closes it, a response closes it, or
/// `stop` fires (after the request in progress, if any, is answered).
///
/// `idle`, if set, bounds the wait for each request head, counted from the
/// previous response (or the connection's start), and the wait for each
/// read of a body.
pub async fn serve<S, A>(
    mut s: S,
    app: &A,
    idle: Option<Duration>,
    mut stop: watch::Receiver<bool>,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
    A: App,
{
    let mut rbuf = BytesMut::with_capacity(READ_CHUNK);
    let mut out = Out::new();
    let mut pending: Option<Pending> = None;
    let mut stopping = *stop.borrow();
    let mut deadline = idle.map(|d| Instant::now() + d);
    loop {
        // Answer every complete request already buffered.
        loop {
            let p = match pending.as_mut() {
                Some(p) => p,
                None if rbuf.is_empty() => break,
                None => match parse_head(&mut rbuf, app) {
                    Parsed::Need => break,
                    Parsed::Ready(p) => pending.insert(p),
                    Parsed::Answer(res, keep_alive) => {
                        let ka = keep_alive && !stopping;
                        out.push(&res, ka);
                        if !ka {
                            out.flush(&mut s).await?;
                            return s.shutdown().await;
                        }
                        deadline = idle.map(|d| Instant::now() + d);
                        continue;
                    }
                },
            };
            let res = match p.framing {
                Framing::Length(l) if rbuf.len() < l => {
                    rbuf.reserve((l - rbuf.len()).min(MAX_RESERVE));
                    if std::mem::take(&mut p.expect_continue) {
                        out.buf.extend_from_slice(CONTINUE);
                    }
                    break;
                }
                Framing::Length(l) => {
                    let res = app.handle(p.ctx, &rbuf[..l]);
                    rbuf.advance(l);
                    res
                }
                Framing::Chunked => match decode_chunked(&mut rbuf, p) {
                    Chunked::Need => {
                        if std::mem::take(&mut p.expect_continue) {
                            out.buf.extend_from_slice(CONTINUE);
                        }
                        break;
                    }
                    Chunked::Done => app.handle(p.ctx, &p.body),
                    Chunked::TooLarge => {
                        out.push(&app.too_large(None, p.limit), false);
                        out.flush(&mut s).await?;
                        return s.shutdown().await;
                    }
                    Chunked::Bad(res) => {
                        out.push(&res, false);
                        out.flush(&mut s).await?;
                        return s.shutdown().await;
                    }
                },
            };
            let ka = p.keep_alive && !res.close && !stopping;
            pending = None;
            out.push(&res, ka);
            if !ka {
                out.flush(&mut s).await?;
                return s.shutdown().await;
            }
            deadline = idle.map(|d| Instant::now() + d);
        }
        if !out.is_empty() {
            out.flush(&mut s).await?;
        }
        if stopping && pending.is_none() && rbuf.is_empty() {
            return s.shutdown().await;
        }
        if rbuf.capacity() - rbuf.len() < 1024 {
            rbuf.reserve(READ_CHUNK);
        }
        let n = tokio::select! {
            // Stop first: a request that arrives with it is answered with
            // `connection: close`.
            biased;
            _ = stop.changed(), if !stopping => {
                stopping = true;
                continue;
            }
            r = s.read_buf(&mut rbuf) => r?,
            _ = sleep_until(deadline) => return Ok(()),
        };
        if n == 0 {
            return Ok(());
        }
        if pending.is_some() {
            deadline = idle.map(|d| Instant::now() + d);
        }
    }
}

async fn sleep_until(deadline: Option<Instant>) {
    match deadline {
        Some(d) => tokio::time::sleep_until(d).await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};

    /// Echoes the body with status 200; `/close` answers and closes,
    /// `/early` answers from the head.
    struct Echo;

    impl App for Echo {
        fn head(&self, h: &Head<'_>) -> Verdict {
            match h.path {
                "/early" => Verdict::Respond(Response::new(404, "early", false)),
                "/close" => Verdict::Respond(Response::new(200, "", true)),
                p => Verdict::Body {
                    limit: 64,
                    ctx: p.len() as u8,
                },
            }
        }

        fn handle(&self, ctx: u8, body: &[u8]) -> Response {
            let mut b = vec![ctx];
            b.extend_from_slice(body);
            Response::new(200, b, false)
        }

        fn too_large(&self, _: Option<usize>, _: usize) -> Response {
            Response::new(413, "too large", true)
        }
    }

    fn start(
        idle: Option<Duration>,
    ) -> (
        DuplexStream,
        watch::Sender<bool>,
        tokio::task::JoinHandle<()>,
    ) {
        let (client, server) = tokio::io::duplex(1 << 16);
        let (tx, rx) = watch::channel(false);
        let task = tokio::spawn(async move {
            let _ = serve(server, &Echo, idle, rx).await;
        });
        (client, tx, task)
    }

    /// Send `req`, then read until the server closes.
    async fn exchange(req: &[u8]) -> String {
        let (mut c, _tx, task) = start(None);
        c.write_all(req).await.unwrap();
        c.shutdown().await.unwrap();
        let mut out = Vec::new();
        c.read_to_end(&mut out).await.unwrap();
        task.await.unwrap();
        String::from_utf8_lossy(&out).into_owned()
    }

    #[tokio::test]
    async fn pipelined_requests_are_answered_in_order() {
        let out = exchange(
            b"POST /a HTTP/1.1\r\ncontent-length: 1\r\n\r\nxPOST /bb HTTP/1.1\r\ncontent-length: 2\r\n\r\nyz",
        )
        .await;
        assert_eq!(
            out,
            "HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\n\x02x\
             HTTP/1.1 200 OK\r\ncontent-length: 3\r\n\r\n\x03yz"
        );
    }

    #[tokio::test]
    async fn chunked_body_with_extensions_and_trailers() {
        let out = exchange(
            b"POST /a HTTP/1.1\r\ntransfer-encoding: chunked\r\n\r\n\
              3;ext=1\r\nabc\r\n2\r\nde\r\n0\r\ntrailer: x\r\n\r\n",
        )
        .await;
        assert_eq!(out, "HTTP/1.1 200 OK\r\ncontent-length: 6\r\n\r\n\x02abcde");
    }

    #[tokio::test]
    async fn malformed_framing_is_refused_and_closes() {
        for (req, status) in [
            (
                &b"POST /a HTTP/1.1\r\ncontent-length: +1\r\n\r\nx"[..],
                "400",
            ),
            (
                b"POST /a HTTP/1.1\r\ncontent-length: 1\r\ncontent-length: 2\r\n\r\nxy",
                "400",
            ),
            (
                b"POST /a HTTP/1.1\r\ncontent-length: 1\r\ntransfer-encoding: chunked\r\n\r\n",
                "400",
            ),
            (
                b"POST /a HTTP/1.1\r\ntransfer-encoding: gzip, chunked\r\n\r\n",
                "501",
            ),
            (
                b"POST /a HTTP/1.1\r\ntransfer-encoding: chunked\r\n\r\n+3\r\nabc\r\n0\r\n\r\n",
                "400",
            ),
            (
                b"POST /a HTTP/1.1\r\ntransfer-encoding: chunked\r\n\r\n3\r\nabcXY",
                "400",
            ),
            (b"POST /a HTTP/1.1\r\ncontent-length: 65\r\n\r\n", "413"),
            (
                b"POST /a HTTP/1.1\r\ntransfer-encoding: chunked\r\n\r\n41\r\n",
                "413",
            ),
            (b"NOT HTTP\r\n\r\n", "400"),
        ] {
            let out = exchange(req).await;
            assert!(
                out.starts_with(&format!("HTTP/1.1 {status} "))
                    && out.contains("connection: close"),
                "{}: {out}",
                String::from_utf8_lossy(req)
            );
            // Nothing after the one response.
            assert_eq!(out.matches("HTTP/1.1").count(), 1, "{out}");
        }
    }

    #[tokio::test]
    async fn oversized_head_is_refused() {
        let mut req = b"POST /a HTTP/1.1\r\nx: ".to_vec();
        req.extend(std::iter::repeat_n(b'a', MAX_HEAD + 1));
        assert!(exchange(&req).await.starts_with("HTTP/1.1 431 "));
    }

    #[tokio::test]
    async fn keep_alive_follows_version_and_connection_header() {
        // HTTP/1.0 closes by default...
        let out =
            exchange(b"POST /a HTTP/1.0\r\ncontent-length: 0\r\n\r\nPOST /a HTTP/1.0\r\n\r\n")
                .await;
        assert_eq!(out.matches("HTTP/1.1 200").count(), 1);
        assert!(out.contains("connection: close"));
        // ...unless asked to keep alive; `close` on 1.1 closes.
        let out = exchange(
            b"POST /a HTTP/1.0\r\nconnection: keep-alive\r\n\r\n\
              POST /a HTTP/1.1\r\nconnection: close\r\n\r\nPOST /a HTTP/1.1\r\n\r\n",
        )
        .await;
        assert_eq!(out.matches("HTTP/1.1 200").count(), 2, "{out}");
    }

    #[tokio::test]
    async fn early_answer_keeps_the_connection_only_without_a_body() {
        let out = exchange(b"POST /early HTTP/1.1\r\n\r\nPOST /a HTTP/1.1\r\n\r\n").await;
        assert_eq!(out.matches("HTTP/1.1").count(), 2, "{out}");
        let out =
            exchange(b"POST /early HTTP/1.1\r\ncontent-length: 1\r\n\r\nxPOST /a HTTP/1.1\r\n\r\n")
                .await;
        assert_eq!(out.matches("HTTP/1.1").count(), 1, "{out}");
        assert!(out.contains("connection: close"));
    }

    #[tokio::test]
    async fn expect_continue_is_answered_before_the_body() {
        let (mut c, _tx, _task) = start(None);
        c.write_all(b"POST /a HTTP/1.1\r\nexpect: 100-continue\r\ncontent-length: 2\r\n\r\n")
            .await
            .unwrap();
        let mut buf = vec![0; CONTINUE.len()];
        c.read_exact(&mut buf).await.unwrap();
        assert_eq!(buf, CONTINUE);
        c.write_all(b"hi").await.unwrap();
        let want = b"HTTP/1.1 200 OK\r\ncontent-length: 3\r\n\r\n\x02hi";
        let mut buf = vec![0; want.len()];
        c.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf[..], want);
    }

    #[tokio::test]
    async fn query_and_absolute_form_are_routed_by_path() {
        let out = exchange(b"POST http://h:1/early?x=1 HTTP/1.1\r\n\r\n").await;
        assert!(out.starts_with("HTTP/1.1 404 "), "{out}");
    }

    #[tokio::test]
    async fn large_bodies_are_written_whole() {
        let body = vec![b'q'; 60];
        let mut req = b"POST /a HTTP/1.1\r\ncontent-length: 60\r\n\r\n".to_vec();
        req.extend_from_slice(&body);
        let out = exchange(&req).await;
        assert!(out.ends_with(&*String::from_utf8_lossy(&body)));
        // By reference: a body over INLINE_BODY between two inline ones.
        let mut o = Out::new();
        o.push(&Response::new(200, "a", false), true);
        o.push(&Response::new(200, vec![b'b'; INLINE_BODY], false), true);
        o.push(&Response::new(200, "c", false), true);
        let mut sink = Vec::new();
        o.flush(&mut sink).await.unwrap();
        let s = String::from_utf8(sink).unwrap();
        assert!(s.ends_with(&format!(
            "{}HTTP/1.1 200 OK\r\ncontent-length: 1\r\n\r\nc",
            "b".repeat(INLINE_BODY)
        )));
        assert!(o.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn idle_timeout_bounds_a_partial_head_and_a_stalled_body() {
        for req in [
            &b"POST /a HTTP/1.1\r\n"[..],
            b"POST /a HTTP/1.1\r\ncontent-length: 5\r\n\r\nab",
        ] {
            let (mut c, _tx, task) = start(Some(Duration::from_secs(5)));
            c.write_all(req).await.unwrap();
            tokio::time::timeout(Duration::from_secs(6), task)
                .await
                .expect("closed after the idle timeout")
                .unwrap();
        }
    }

    #[tokio::test]
    async fn stop_finishes_the_request_in_progress() {
        let (mut c, tx, task) = start(None);
        c.write_all(b"POST /a HTTP/1.1\r\ncontent-length: 2\r\n\r\nh")
            .await
            .unwrap();
        tokio::task::yield_now().await;
        tx.send(true).unwrap();
        c.write_all(b"i").await.unwrap();
        let mut out = Vec::new();
        c.read_to_end(&mut out).await.unwrap();
        task.await.unwrap();
        assert_eq!(
            String::from_utf8(out).unwrap(),
            "HTTP/1.1 200 OK\r\ncontent-length: 3\r\nconnection: close\r\n\r\n\x02hi"
        );
    }
}
