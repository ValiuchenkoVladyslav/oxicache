//! The HTTP/1.1 server under [`crate::http`]: `httparse` for the request
//! head, `Content-Length` and chunked request bodies, keep-alive and
//! pipelining. Only what the HTTP front end needs, not a general server:
//! every response has a `content-length` body, nothing streams, and there
//! is no upgrade, no HTTP/2 and no response trailers.
//!
//! Every complete request in the read buffer is answered before one flush,
//! so a pipelining client gets its responses in one write.

use std::future::Future;
use std::io;
use std::task::Poll;
use std::time::Duration;

use bytes::{Buf, Bytes, BytesMut};
use oxicache_wire::io::{FrameWriter, INLINE_BODY};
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
const CONTINUE: &[u8] = b"HTTP/1.1 100 Continue\r\n\r\n";
/// Responses queued past this are flushed before the next request is
/// parsed, so a burst of pipelined requests cannot queue unbounded output.
const MAX_OUT: usize = 1 << 20;
/// A read buffer grown past this by a large body is replaced once the body
/// is answered, so it does not keep its peak size for the connection's life.
const MAX_KEPT: usize = 1 << 20;
/// Lingering close: after the last response, input is read and dropped for
/// up to this long (and until a read waits longer than `LINGER_READ`), so a
/// client still sending a body it was refused gets the response rather
/// than a reset.
const LINGER: Duration = Duration::from_secs(5);
const LINGER_READ: Duration = Duration::from_secs(1);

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
    /// Extra header lines, each starting with `\r\n`.
    pub headers: &'static str,
}

impl Response {
    pub fn new(status: u16, body: impl Into<Bytes>, close: bool) -> Self {
        Self {
            status,
            body: body.into(),
            close,
            headers: "",
        }
    }

    pub fn with_headers(self, headers: &'static str) -> Self {
        Self { headers, ..self }
    }
}

pub trait App {
    fn head(&self, head: &Head<'_>) -> Verdict;
    fn handle(&self, ctx: u8, body: &[u8]) -> Response;
}

enum Framing {
    Length(usize),
    Chunked(Chunks),
}

/// A chunked body being decoded.
struct Chunks {
    /// The body decoded so far.
    body: BytesMut,
    limit: usize,
    /// Bytes left in the current chunk; `None` before a size line.
    left: Option<usize>,
}

/// What the request asks of its response's framing. The default, for a
/// request refused as malformed, closes the connection.
#[derive(Clone, Copy, Default)]
struct Reply {
    keep_alive: bool,
    /// HTTP/1.0, which needs an explicit `connection: keep-alive` to stay
    /// open.
    http10: bool,
    /// HEAD: the response goes without its body.
    head: bool,
}

/// A request whose head is parsed and whose body is still arriving.
struct Pending {
    ctx: u8,
    framing: Framing,
    reply: Reply,
    /// `Expect: 100-continue` not yet answered.
    expect_continue: bool,
}

/// Queue `res` on `out`: the head copied, the body by [`FrameWriter`]'s
/// copy-or-reference rule.
fn push(out: &mut FrameWriter, res: Response, r: Reply) {
    out.put_slice(status_line(res.status));
    out.put_slice(itoa::Buffer::new().format(res.body.len()).as_bytes());
    if !r.keep_alive {
        out.put_slice(b"\r\nconnection: close");
    } else if r.http10 {
        out.put_slice(b"\r\nconnection: keep-alive");
    }
    out.put_slice(res.headers.as_bytes());
    out.put_slice(b"\r\n\r\n");
    if !r.head {
        out.put_bytes(res.body);
    }
}

/// The status line and the start of the `content-length` header.
fn status_line(status: u16) -> &'static [u8] {
    match status {
        200 => b"HTTP/1.1 200 OK\r\ncontent-length: ",
        400 => b"HTTP/1.1 400 Bad Request\r\ncontent-length: ",
        401 => b"HTTP/1.1 401 Unauthorized\r\ncontent-length: ",
        404 => b"HTTP/1.1 404 Not Found\r\ncontent-length: ",
        405 => b"HTTP/1.1 405 Method Not Allowed\r\ncontent-length: ",
        413 => b"HTTP/1.1 413 Content Too Large\r\ncontent-length: ",
        431 => b"HTTP/1.1 431 Request Header Fields Too Large\r\ncontent-length: ",
        501 => b"HTTP/1.1 501 Not Implemented\r\ncontent-length: ",
        _ => b"HTTP/1.1 500 Internal Server Error\r\ncontent-length: ",
    }
}

/// The 413 for a body over `limit`: `claimed` is its `Content-Length`,
/// `None` for a chunked body.
fn too_large(claimed: Option<usize>, limit: usize) -> Response {
    let msg = match claimed {
        Some(n) => format!("frame body of {n} bytes exceeds the limit"),
        None => format!("frame body exceeds the limit of {limit} bytes"),
    };
    Response::new(413, msg, true)
}

fn bad(status: u16, msg: &'static str) -> Response {
    Response::new(status, msg, true)
}

/// A non-empty run of digits in `radix`, `None` past `usize`; std's
/// parsers would also take a sign.
fn parse_digits(v: &[u8], radix: u32) -> Option<usize> {
    if v.is_empty() {
        return None;
    }
    v.iter().try_fold(0usize, |n, &c| {
        let d = char::from(c).to_digit(radix)?;
        n.checked_mul(radix as usize)?.checked_add(d as usize)
    })
}

fn find_crlf(b: &[u8]) -> Option<usize> {
    b.windows(2).position(|w| w == b"\r\n")
}

/// Control characters other than HTAB, bare CR and LF among them: never
/// valid in a chunk line or a trailer, and how a lenient proxy in front
/// would be made to see a different message boundary.
fn has_ctl(line: &[u8]) -> bool {
    line.iter().any(|&c| (c < 0x20 && c != b'\t') || c == 0x7f)
}

enum Chunked {
    Need,
    Done,
    Bad(Response),
}

/// Decode chunked framing from `buf` into `c.body`.
fn decode_chunked(buf: &mut BytesMut, c: &mut Chunks) -> Chunked {
    loop {
        match c.left {
            // The CRLF that ends a chunk's data.
            Some(0) => {
                if buf.len() < 2 {
                    return Chunked::Need;
                }
                if &buf[..2] != b"\r\n" {
                    return Chunked::Bad(bad(400, "malformed chunk"));
                }
                buf.advance(2);
                c.left = None;
            }
            Some(n) => {
                if buf.is_empty() {
                    return Chunked::Need;
                }
                let take = n.min(buf.len());
                c.body.extend_from_slice(&buf[..take]);
                buf.advance(take);
                c.left = Some(n - take);
            }
            None => {
                let Some(eol) = find_crlf(buf) else {
                    if buf.len() > 1024 {
                        return Chunked::Bad(bad(400, "malformed chunk size"));
                    }
                    return Chunked::Need;
                };
                // Chunk extensions (`;name=value`, after optional whitespace)
                // are allowed and ignored.
                let line = &buf[..eol];
                let digits = match line.iter().position(|&c| c == b';') {
                    Some(i) => line[..i].trim_ascii_end(),
                    None => line,
                };
                // Past 15 significant hex digits is malformed, not too large.
                let size = parse_digits(digits, 16).filter(|&n| n < 1 << 60 && !has_ctl(line));
                let Some(size) = size else {
                    return Chunked::Bad(bad(400, "malformed chunk size"));
                };
                if size == 0 {
                    // The last chunk, then trailer lines up to an empty one;
                    // trailers are not read.
                    let mut at = eol + 2;
                    while let Some(e) = find_crlf(&buf[at..]) {
                        let line = &buf[at..at + e];
                        at += e + 2;
                        if line.is_empty() {
                            buf.advance(at);
                            return Chunked::Done;
                        }
                        if has_ctl(line) || !line.contains(&b':') {
                            return Chunked::Bad(bad(400, "malformed trailer"));
                        }
                    }
                    if buf.len() > MAX_HEAD {
                        return Chunked::Bad(bad(431, "trailers too large"));
                    }
                    return Chunked::Need;
                }
                if c.body.len().saturating_add(size) > c.limit {
                    return Chunked::Bad(too_large(None, c.limit));
                }
                buf.advance(eol + 2);
                c.left = Some(size);
            }
        }
    }
}

enum Parsed {
    Need,
    Ready(Pending),
    /// Refuse the request, closing the connection; `true` for HEAD.
    Answer(Response, bool),
    /// The application's answer from the head, without reading a body.
    Respond(Response, Reply),
}

fn parse_head<A: App>(buf: &mut BytesMut, app: &A) -> Parsed {
    let mut headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
    let mut req = httparse::Request::new(&mut headers);
    let parsed = req.parse(buf);
    // Refusals of a HEAD request go without their body too.
    let head = req.method == Some("HEAD");
    let refuse = |res| Parsed::Answer(res, head);
    let n = match parsed {
        Ok(httparse::Status::Complete(n)) => n,
        Ok(httparse::Status::Partial) if buf.len() > MAX_HEAD => {
            return refuse(bad(431, "request head too large"));
        }
        Ok(httparse::Status::Partial) => return Parsed::Need,
        Err(httparse::Error::TooManyHeaders) => {
            return refuse(bad(431, "too many headers"));
        }
        Err(_) => return refuse(bad(400, "malformed request")),
    };
    if n > MAX_HEAD {
        return refuse(bad(431, "request head too large"));
    }
    let method = match req.method {
        Some("GET") => Method::Get,
        Some("POST") => Method::Post,
        _ => Method::Other,
    };
    let http10 = req.version == Some(0);
    let (mut close, mut keep_alive_token) = (false, false);
    let mut length = None;
    let mut chunked = false;
    let mut authorization = None;
    let mut host = false;
    let mut expect_continue = false;
    for h in req.headers.iter() {
        let name = h.name;
        if name.eq_ignore_ascii_case("content-length") {
            match (parse_digits(h.value.trim_ascii(), 10), length) {
                (None, _) => return refuse(bad(400, "malformed content-length")),
                (Some(v), Some(l)) if v != l => {
                    return refuse(bad(400, "conflicting content-length"));
                }
                (v, _) => length = v,
            }
        } else if name.eq_ignore_ascii_case("transfer-encoding") {
            // Only plain `chunked`, once: anything else would need decoding
            // this server does not do, and is a smuggling vector besides.
            if chunked || !h.value.trim_ascii().eq_ignore_ascii_case(b"chunked") {
                return refuse(bad(501, "unsupported transfer-encoding"));
            }
            chunked = true;
        } else if name.eq_ignore_ascii_case("connection") {
            for t in h.value.split(|&c| c == b',').map(<[u8]>::trim_ascii) {
                close |= t.eq_ignore_ascii_case(b"close");
                keep_alive_token |= t.eq_ignore_ascii_case(b"keep-alive");
            }
        } else if name.eq_ignore_ascii_case("authorization") {
            authorization = Some(h.value);
        } else if name.eq_ignore_ascii_case("host") {
            if host {
                return refuse(bad(400, "duplicate host"));
            }
            host = true;
        } else if name.eq_ignore_ascii_case("expect") {
            // HTTP/1.0 predates Expect; such a request is not answered 100.
            expect_continue = !http10 && h.value.trim_ascii().eq_ignore_ascii_case(b"100-continue");
        }
    }
    if chunked && length.is_some() {
        return refuse(bad(400, "content-length with chunked"));
    }
    if !http10 && !host {
        return refuse(bad(400, "missing host"));
    }
    // `close` wins over `keep-alive`, in any order. HTTP/1.0 has no chunked
    // framing, so a 1.0 message that uses it is answered and the connection
    // closed (RFC 9112, section 6.1).
    let mut reply = Reply {
        keep_alive: !close && (!http10 || keep_alive_token && !chunked),
        http10,
        head,
    };
    let path = route_path(req.path.unwrap_or("/"));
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
            reply.keep_alive &= !chunked && length.unwrap_or(0) == 0;
            return Parsed::Respond(res, reply);
        }
    };
    let framing = match length {
        Some(l) if l > limit => return refuse(too_large(Some(l), limit)),
        Some(l) => Framing::Length(l),
        None if chunked => Framing::Chunked(Chunks {
            body: BytesMut::new(),
            limit,
            left: None,
        }),
        None => Framing::Length(0),
    };
    Parsed::Ready(Pending {
        ctx,
        framing,
        reply,
        expect_continue,
    })
}

/// The path a request target names, without its query. Origin form
/// (`/path`) is the common case; absolute form (`http://host/path`) drops
/// the scheme and authority. The query goes first, so nothing in it is read
/// as an authority or path. Anything else (`*`) is returned as is and
/// matches no route.
fn route_path(target: &str) -> &str {
    let t = target.split_once('?').map_or(target, |(p, _)| p);
    if t.starts_with('/') {
        return t;
    }
    match t.split_once("://") {
        Some((scheme, rest))
            if scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https") =>
        {
            rest.find('/').map_or("/", |i| &rest[i..])
        }
        _ => t,
    }
}

/// The response to the request at the head of `rbuf`, with what the request
/// asks of it; `None` until more input arrives.
fn next<A: App>(
    rbuf: &mut BytesMut,
    pending: &mut Option<Pending>,
    app: &A,
    out: &mut FrameWriter,
) -> Option<(Response, Reply)> {
    let p = match pending {
        Some(p) => p,
        // Skips zeroing the header array when there is nothing to parse.
        None if rbuf.is_empty() => return None,
        None => match parse_head(rbuf, app) {
            Parsed::Need => return None,
            Parsed::Ready(p) => pending.insert(p),
            Parsed::Answer(res, head) => {
                return Some((
                    res,
                    Reply {
                        head,
                        ..Reply::default()
                    },
                ));
            }
            Parsed::Respond(res, r) => return Some((res, r)),
        },
    };
    let res = match &mut p.framing {
        Framing::Length(l) if rbuf.len() < *l => {
            rbuf.reserve((*l - rbuf.len()).min(MAX_RESERVE));
            None
        }
        Framing::Length(l) => {
            let res = app.handle(p.ctx, &rbuf[..*l]);
            rbuf.advance(*l);
            Some(res)
        }
        Framing::Chunked(c) => match decode_chunked(rbuf, c) {
            Chunked::Need => None,
            Chunked::Done => Some(app.handle(p.ctx, &c.body)),
            Chunked::Bad(res) => {
                let head = p.reply.head;
                return Some((
                    res,
                    Reply {
                        head,
                        ..Reply::default()
                    },
                ));
            }
        },
    };
    let Some(res) = res else {
        if std::mem::take(&mut p.expect_continue) {
            out.put_slice(CONTINUE);
        }
        return None;
    };
    let r = p.reply;
    *pending = None;
    Some((res, r))
}

/// Serve one connection until the peer closes it, a response closes it, or
/// `stop` fires (after the request in progress, if any, is answered).
///
/// Until the first response that keeps the connection open, which only an
/// authenticated request gets, every wait is bounded by `first_deadline`
/// as well, so a peer that never authenticates holds its slot no longer
/// than on the TCP front end. `idle`, if set, bounds the wait for each
/// request head (counted from the previous response), each read of a body,
/// and each flush.
pub async fn serve<S, A>(
    mut s: S,
    app: &A,
    idle: Option<Duration>,
    first_deadline: Instant,
    mut stop: watch::Receiver<bool>,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
    A: App,
{
    let mut rbuf = BytesMut::with_capacity(READ_CHUNK);
    let mut out = FrameWriter::with_capacity(4096, INLINE_BODY);
    let mut pending: Option<Pending> = None;
    let mut stopping = *stop.borrow();
    let mut first = Some(first_deadline);
    let mut deadline = until(idle, first);
    // The read buffer held more than MAX_KEPT: replace it once that input is
    // answered. Not `capacity()`, which only counts space past the read
    // position and so can be small while the whole allocation is not.
    let mut grown = false;
    loop {
        // Answer the complete requests already buffered, up to MAX_OUT of
        // responses at a time.
        let (mut close, mut answered) = (false, false);
        while !close && out.len() < MAX_OUT {
            let Some((res, mut r)) = next(&mut rbuf, &mut pending, app, &mut out) else {
                break;
            };
            r.keep_alive &= !res.close && !stopping;
            close = !r.keep_alive;
            push(&mut out, res, r);
            answered = true;
            if !close {
                first = None;
            }
        }
        // Only an authenticated head gets its body read.
        if pending.is_some() {
            first = None;
        }
        let full = out.len() >= MAX_OUT;
        if !out.is_empty() {
            let flush = async {
                out.flush(&mut s).await?;
                s.flush().await
            };
            // Without an idle timeout, the last flush is still bounded.
            let limit = idle.or(close.then_some(LINGER));
            if soon(|| until(limit, first), flush).await?.is_none() {
                return Ok(());
            }
        }
        if close || stopping && pending.is_none() && rbuf.is_empty() {
            return linger(s).await;
        }
        // The wait for the next head counts from the end of the flush; a
        // body read, from the last read.
        if answered || pending.is_some() {
            deadline = until(idle, first);
        }
        if full {
            // More requests may be buffered: answer them before reading,
            // but notice a stop, which only the read below would see.
            stopping |= stop.has_changed().unwrap_or(true);
            continue;
        }
        if grown && pending.is_none() && rbuf.len() < READ_CHUNK {
            let mut fresh = BytesMut::with_capacity(READ_CHUNK);
            fresh.extend_from_slice(&rbuf);
            rbuf = fresh;
            grown = false;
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
            r = crate::tcp::by(deadline, s.read_buf(&mut rbuf)) => match r? {
                Some(n) => n,
                // Timed out: nothing was answered, so nothing to linger for.
                None => return Ok(()),
            },
        };
        if n == 0 {
            return linger(s).await;
        }
        grown |= rbuf.len() > MAX_KEPT;
    }
}

/// Close the write side (a TLS `close_notify` first), then read and drop
/// whatever the peer still sends, for at most [`LINGER`]: closing with
/// unread input would reset the connection, and a client still sending a
/// refused body would see the reset instead of the response.
async fn linger<S: AsyncRead + AsyncWrite + Unpin>(mut s: S) -> io::Result<()> {
    // Its own buffer: the read buffer may be large and is dropped now.
    let mut buf = BytesMut::new();
    let _ = crate::tcp::by(Some(Instant::now() + LINGER_READ), s.shutdown()).await;
    let end = Instant::now() + LINGER;
    loop {
        buf.clear();
        buf.reserve(READ_CHUNK);
        let wait = (Instant::now() + LINGER_READ).min(end);
        match crate::tcp::by(Some(wait), s.read_buf(&mut buf)).await {
            Ok(Some(n)) if n > 0 => {}
            _ => return Ok(()),
        }
    }
}

/// `now + idle`, but no later than `cap`; `None` for no deadline. An idle
/// timeout too far away to represent is none.
fn until(idle: Option<Duration>, cap: Option<Instant>) -> Option<Instant> {
    match (idle.and_then(|d| Instant::now().checked_add(d)), cap) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// [`crate::tcp::by`] with the deadline taken only if `fut` does not
/// complete on its first poll: no clock read and no timer for the common
/// flush, one write into an empty socket buffer.
async fn soon<T>(
    deadline: impl FnOnce() -> Option<Instant>,
    fut: impl Future<Output = io::Result<T>>,
) -> io::Result<Option<T>> {
    let mut fut = std::pin::pin!(fut);
    match std::future::poll_fn(|cx| Poll::Ready(fut.as_mut().poll(cx))).await {
        Poll::Ready(r) => r.map(Some),
        Poll::Pending => crate::tcp::by(deadline(), fut).await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};

    /// Echoes the body with status 200; `/close` answers and closes,
    /// `/early` answers from the head, `/big` answers 600 KiB.
    struct Echo;

    const BIG: usize = 600 << 10;

    impl App for Echo {
        fn head(&self, h: &Head<'_>) -> Verdict {
            match h.path {
                "/early" => Verdict::Respond(Response::new(404, "early", false)),
                "/close" => Verdict::Respond(Response::new(200, "", true)),
                "/big" => Verdict::Respond(Response::new(200, vec![b'b'; BIG], false)),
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
    }

    type Conn = (
        DuplexStream,
        watch::Sender<bool>,
        tokio::task::JoinHandle<()>,
    );

    fn start(idle: Option<Duration>) -> Conn {
        start_with(idle, Duration::from_secs(3600))
    }

    fn start_with(idle: Option<Duration>, first: Duration) -> Conn {
        let (client, server) = tokio::io::duplex(1 << 16);
        let (tx, rx) = watch::channel(false);
        let task = tokio::spawn(async move {
            let _ = serve(server, &Echo, idle, Instant::now() + first, rx).await;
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

    /// Read exactly `want` from `c`.
    async fn expect(c: &mut DuplexStream, want: &[u8]) {
        let mut buf = vec![0; want.len()];
        c.read_exact(&mut buf).await.unwrap();
        assert_eq!(String::from_utf8_lossy(&buf), String::from_utf8_lossy(want));
    }

    /// Requests sent at once, then the client's write side closed, and every
    /// byte the server answers before it closes.
    #[tokio::test]
    async fn requests_get_exactly_these_answers() {
        const OK_1: &str = "HTTP/1.1 200 OK\r\ncontent-length: 1\r\n\r\n\x02";
        const OK_1_CLOSE: &str =
            "HTTP/1.1 200 OK\r\ncontent-length: 1\r\nconnection: close\r\n\r\n\x02";
        const EARLY: &str = "HTTP/1.1 404 Not Found\r\ncontent-length: 5\r\n\r\nearly";
        let cases: &[(&[u8], &str)] = &[
            // Pipelined requests are answered in order.
            (
                b"POST /a HTTP/1.1\r\nhost: h\r\ncontent-length: 1\r\n\r\nx\
                  POST /bb HTTP/1.1\r\nhost: h\r\ncontent-length: 2\r\n\r\nyz",
                "HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\n\x02x\
                 HTTP/1.1 200 OK\r\ncontent-length: 3\r\n\r\n\x03yz",
            ),
            // Chunk extensions and trailers are skipped, zero-padded sizes
            // accepted.
            (
                b"POST /a HTTP/1.1\r\nhost: h\r\ntransfer-encoding: chunked\r\n\r\n\
                  3;ext=1\r\nabc\r\n2\r\nde\r\n0\r\ntrailer: x\r\n\r\n",
                "HTTP/1.1 200 OK\r\ncontent-length: 6\r\n\r\n\x02abcde",
            ),
            (
                b"POST /a HTTP/1.1\r\nhost: h\r\ntransfer-encoding: chunked\r\n\r\n\
                  00000000000000002\r\nhi\r\n00000000000000000\r\n\r\n",
                "HTTP/1.1 200 OK\r\ncontent-length: 3\r\n\r\n\x02hi",
            ),
            // An answer from the head keeps the connection only without a
            // body to skip; the route is the path of the target.
            (
                b"POST /early HTTP/1.1\r\nhost: h\r\n\r\nPOST /a HTTP/1.1\r\nhost: h\r\n\r\n",
                &[EARLY, OK_1].concat(),
            ),
            (
                b"POST /early HTTP/1.1\r\nhost: h\r\ncontent-length: 1\r\n\r\nx\
                  POST /a HTTP/1.1\r\nhost: h\r\n\r\n",
                "HTTP/1.1 404 Not Found\r\ncontent-length: 5\r\nconnection: close\r\n\r\nearly",
            ),
            (b"POST http://h:1/early?x=1 HTTP/1.1\r\nhost: h\r\n\r\n", EARLY),
            // HEAD gets the length without the body, on every path.
            (
                b"HEAD /early HTTP/1.1\r\nhost: h\r\n\r\n",
                "HTTP/1.1 404 Not Found\r\ncontent-length: 5\r\n\r\n",
            ),
            (
                b"HEAD /a HTTP/1.1\r\nhost: h\r\n\r\n",
                "HTTP/1.1 200 OK\r\ncontent-length: 1\r\n\r\n",
            ),
            // HTTP/1.0 closes by default...
            (
                b"POST /a HTTP/1.0\r\ncontent-length: 0\r\n\r\nPOST /a HTTP/1.0\r\n\r\n",
                OK_1_CLOSE,
            ),
            // ...unless asked to keep alive, which is acknowledged (or a 1.0
            // client would not reuse it); `close` on 1.1 closes.
            (
                b"POST /a HTTP/1.0\r\nconnection: keep-alive\r\n\r\n\
                  POST /a HTTP/1.1\r\nhost: h\r\nconnection: close\r\n\r\n\
                  POST /a HTTP/1.1\r\nhost: h\r\n\r\n",
                &[
                    "HTTP/1.1 200 OK\r\ncontent-length: 1\r\nconnection: keep-alive\r\n\r\n\x02",
                    OK_1_CLOSE,
                ]
                .concat(),
            ),
            // `close` wins whatever the order.
            (
                b"POST /a HTTP/1.0\r\nconnection: close, keep-alive\r\n\r\nPOST /a HTTP/1.0\r\n\r\n",
                OK_1_CLOSE,
            ),
            // HTTP/1.0 with chunked framing is answered, then closed.
            (
                b"POST /a HTTP/1.0\r\nconnection: keep-alive\r\ntransfer-encoding: chunked\r\n\r\n\
                  0\r\n\r\nPOST /a HTTP/1.0\r\n\r\n",
                OK_1_CLOSE,
            ),
            // No 100 Continue for HTTP/1.0.
            (
                b"POST /a HTTP/1.0\r\nexpect: 100-continue\r\ncontent-length: 1\r\n\r\nx",
                "HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\n\x02x",
            ),
        ];
        for (req, want) in cases {
            assert_eq!(
                exchange(req).await,
                *want,
                "{}",
                String::from_utf8_lossy(req)
            );
        }
    }

    #[tokio::test]
    async fn malformed_requests_are_refused_and_close() {
        let cases: &[(&[u8], &str)] = &[
            (
                b"POST /a HTTP/1.1\r\nhost: h\r\ncontent-length: +1\r\n\r\nx",
                "400 Bad Request\r\ncontent-length: 24\r\nconnection: close\r\n\r\nmalformed content-length",
            ),
            (
                b"POST /a HTTP/1.1\r\nhost: h\r\ncontent-length: 1\r\ncontent-length: 2\r\n\r\nxy",
                "400 Bad Request\r\ncontent-length: 26\r\nconnection: close\r\n\r\nconflicting content-length",
            ),
            (
                b"POST /a HTTP/1.1\r\nhost: h\r\ncontent-length: 1\r\ntransfer-encoding: chunked\r\n\r\n",
                "400 Bad Request\r\ncontent-length: 27\r\nconnection: close\r\n\r\ncontent-length with chunked",
            ),
            (
                b"POST /a HTTP/1.1\r\nhost: h\r\ntransfer-encoding: gzip, chunked\r\n\r\n",
                "501 Not Implemented\r\ncontent-length: 29\r\nconnection: close\r\n\r\nunsupported transfer-encoding",
            ),
            (
                b"POST /a HTTP/1.1\r\nhost: h\r\ntransfer-encoding: chunked\r\n\r\n+3\r\nabc\r\n0\r\n\r\n",
                "400 Bad Request\r\ncontent-length: 20\r\nconnection: close\r\n\r\nmalformed chunk size",
            ),
            (
                b"POST /a HTTP/1.1\r\nhost: h\r\ntransfer-encoding: chunked\r\n\r\n3\r\nabcXY",
                "400 Bad Request\r\ncontent-length: 15\r\nconnection: close\r\n\r\nmalformed chunk",
            ),
            // Refusals of HEAD carry the length but not the body.
            (
                b"HEAD /a HTTP/1.1\r\n\r\n",
                "400 Bad Request\r\ncontent-length: 12\r\nconnection: close\r\n\r\n",
            ),
            (
                b"HEAD /a HTTP/1.1\r\nhost: h\r\ncontent-length: 65\r\n\r\n",
                "413 Content Too Large\r\ncontent-length: 40\r\nconnection: close\r\n\r\n",
            ),
            (
                b"HEAD /a HTTP/1.1\r\nhost: h\r\ntransfer-encoding: chunked\r\n\r\n+3\r\n",
                "400 Bad Request\r\ncontent-length: 20\r\nconnection: close\r\n\r\n",
            ),
            (
                b"POST /a HTTP/1.1\r\nhost: h\r\ncontent-length: 65\r\n\r\n",
                "413 Content Too Large\r\ncontent-length: 40\r\nconnection: close\r\n\r\n\
                 frame body of 65 bytes exceeds the limit",
            ),
            (
                b"POST /a HTTP/1.1\r\nhost: h\r\ntransfer-encoding: chunked\r\n\r\n41\r\n",
                "413 Content Too Large\r\ncontent-length: 40\r\nconnection: close\r\n\r\n\
                 frame body exceeds the limit of 64 bytes",
            ),
            (
                b"NOT HTTP\r\n\r\n",
                "400 Bad Request\r\ncontent-length: 17\r\nconnection: close\r\n\r\nmalformed request",
            ),
            (
                b"POST /a HTTP/1.1\r\n\r\n",
                "400 Bad Request\r\ncontent-length: 12\r\nconnection: close\r\n\r\nmissing host",
            ),
            (
                b"POST /a HTTP/1.1\r\nhost: a\r\nhost: b\r\n\r\n",
                "400 Bad Request\r\ncontent-length: 14\r\nconnection: close\r\n\r\nduplicate host",
            ),
            // 16 significant hex digits: malformed, not too large.
            (
                b"POST /a HTTP/1.1\r\nhost: h\r\ntransfer-encoding: chunked\r\n\r\n01000000000000000\r\n",
                "400 Bad Request\r\ncontent-length: 20\r\nconnection: close\r\n\r\nmalformed chunk size",
            ),
            // Bare LF in a chunk line or a trailer.
            (
                b"POST /a HTTP/1.1\r\nhost: h\r\ntransfer-encoding: chunked\r\n\r\n2;a\nX\r\nhi\r\n0\r\n\r\n",
                "400 Bad Request\r\ncontent-length: 20\r\nconnection: close\r\n\r\nmalformed chunk size",
            ),
            (
                b"POST /a HTTP/1.1\r\nhost: h\r\ntransfer-encoding: chunked\r\n\r\n0\r\nfoo\nGET /x HTTP/1.1\r\n\r\n",
                "400 Bad Request\r\ncontent-length: 17\r\nconnection: close\r\n\r\nmalformed trailer",
            ),
            (
                b"POST /a HTTP/1.1\r\nhost: h\r\ntransfer-encoding: chunked\r\n\r\n0\r\nno colon\r\n\r\n",
                "400 Bad Request\r\ncontent-length: 17\r\nconnection: close\r\n\r\nmalformed trailer",
            ),
        ];
        for (req, want) in cases {
            // Nothing after the one response.
            let want = format!("HTTP/1.1 {want}");
            assert_eq!(
                exchange(req).await,
                want,
                "{}",
                String::from_utf8_lossy(req)
            );
        }
    }

    #[tokio::test]
    async fn oversized_head_is_refused() {
        let mut req = b"POST /a HTTP/1.1\r\nhost: h\r\nx: ".to_vec();
        req.extend(std::iter::repeat_n(b'a', MAX_HEAD + 1));
        assert!(exchange(&req).await.starts_with("HTTP/1.1 431 "));
    }

    #[tokio::test]
    async fn expect_continue_is_answered_before_the_body() {
        let (mut c, _tx, _task) = start(None);
        c.write_all(
            b"POST /a HTTP/1.1\r\nhost: h\r\nexpect: 100-continue\r\ncontent-length: 2\r\n\r\n",
        )
        .await
        .unwrap();
        expect(&mut c, CONTINUE).await;
        c.write_all(b"hi").await.unwrap();
        expect(
            &mut c,
            b"HTTP/1.1 200 OK\r\ncontent-length: 3\r\n\r\n\x02hi",
        )
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn idle_timeout_bounds_a_partial_head_and_a_stalled_body() {
        for req in [
            &b"POST /a HTTP/1.1\r\nhost: h\r\n"[..],
            b"POST /a HTTP/1.1\r\nhost: h\r\ncontent-length: 5\r\n\r\nab",
        ] {
            let (mut c, _tx, task) = start(Some(Duration::from_secs(5)));
            c.write_all(req).await.unwrap();
            // The idle timeout, then up to one LINGER_READ.
            tokio::time::timeout(Duration::from_secs(7), task)
                .await
                .expect("closed after the idle timeout")
                .unwrap();
        }
    }

    #[tokio::test]
    async fn stop_finishes_the_request_in_progress() {
        let (mut c, tx, task) = start(None);
        c.write_all(b"POST /a HTTP/1.1\r\nhost: h\r\ncontent-length: 2\r\n\r\nh")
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

    #[test]
    fn the_route_is_the_path_before_the_query() {
        for (target, path) in [
            ("/get", "/get"),
            ("/get?next=http://h/del", "/get"),
            ("http://h?x=/set", "/"),
            ("HTTPS://h:1/early?x", "/early"),
            ("http://h", "/"),
            ("ftp://h/get", "ftp://h/get"),
            ("*", "*"),
        ] {
            assert_eq!(route_path(target), path, "{target}");
        }
    }

    #[tokio::test]
    async fn a_refused_body_is_drained_so_the_client_reads_the_answer() {
        // Answered from the head and closed; without the lingering read the
        // server would drop its end and this write would fail.
        let (mut c, _tx, task) = start(None);
        c.write_all(b"POST /early HTTP/1.1\r\nhost: h\r\ncontent-length: 1000000\r\n\r\n")
            .await
            .unwrap();
        c.write_all(&vec![b'x'; 1_000_000]).await.unwrap();
        c.shutdown().await.unwrap();
        let mut out = Vec::new();
        c.read_to_end(&mut out).await.unwrap();
        task.await.unwrap();
        assert!(String::from_utf8_lossy(&out).starts_with("HTTP/1.1 404 "));
    }

    #[tokio::test]
    async fn output_past_the_cap_arrives_whole_and_in_order() {
        let (mut c, _tx, _task) = start(None);
        c.write_all(&b"POST /big HTTP/1.1\r\nhost: h\r\n\r\n".repeat(4))
            .await
            .unwrap();
        let one = format!(
            "HTTP/1.1 200 OK\r\ncontent-length: {BIG}\r\n\r\n{}",
            "b".repeat(BIG)
        );
        let mut buf = vec![0; one.len() * 4];
        c.read_exact(&mut buf).await.unwrap();
        assert!(buf == one.repeat(4).into_bytes());
    }

    #[tokio::test(start_paused = true)]
    async fn a_peer_that_never_reads_is_cut_at_the_idle_timeout() {
        let (mut c, _tx, task) = start(Some(Duration::from_secs(5)));
        c.write_all(&b"POST /big HTTP/1.1\r\nhost: h\r\n\r\n".repeat(4))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(7), task)
            .await
            .expect("closed though its responses were never read")
            .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn an_unauthenticated_peer_is_cut_at_the_first_deadline() {
        // No idle timeout at all: the first deadline still applies...
        let (mut c, _tx, task) = start_with(None, Duration::from_secs(30));
        c.write_all(b"POST /a HTTP/1.1\r\n").await.unwrap();
        tokio::time::timeout(Duration::from_secs(32), task)
            .await
            .expect("closed at the first deadline")
            .unwrap();
        // ...until a response keeps the connection open.
        let (mut c, _tx, task) = start_with(None, Duration::from_secs(30));
        c.write_all(b"POST /a HTTP/1.1\r\nhost: h\r\n\r\n")
            .await
            .unwrap();
        let mut buf = [0; 64];
        let _ = c.read(&mut buf).await.unwrap();
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert!(!task.is_finished());
    }

    #[tokio::test(start_paused = true)]
    async fn an_authenticated_body_is_not_held_to_the_first_deadline() {
        let (mut c, _tx, _task) =
            start_with(Some(Duration::from_secs(300)), Duration::from_secs(30));
        c.write_all(b"POST /a HTTP/1.1\r\nhost: h\r\ncontent-length: 2\r\n\r\nh")
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_secs(60)).await;
        c.write_all(b"i").await.unwrap();
        expect(
            &mut c,
            b"HTTP/1.1 200 OK\r\ncontent-length: 3\r\n\r\n\x02hi",
        )
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_wait_for_a_request_counts_from_the_end_of_the_flush() {
        let (mut c, _tx, _task) = start(Some(Duration::from_secs(5)));
        c.write_all(b"POST /big HTTP/1.1\r\nhost: h\r\n\r\n")
            .await
            .unwrap();
        // A slow reader: the flush takes 4 s of the 5...
        tokio::time::sleep(Duration::from_secs(4)).await;
        let mut buf = vec![0; BIG + 64];
        let head = format!("HTTP/1.1 200 OK\r\ncontent-length: {BIG}\r\n\r\n");
        c.read_exact(&mut buf[..head.len() + BIG]).await.unwrap();
        // ...and the next request, 2 s later, is still answered.
        tokio::time::sleep(Duration::from_secs(2)).await;
        c.write_all(b"POST /a HTTP/1.1\r\nhost: h\r\n\r\n")
            .await
            .unwrap();
        expect(&mut c, b"HTTP/1.1 200 OK\r\ncontent-length: 1\r\n\r\n\x02").await;
    }

    #[tokio::test]
    async fn stop_is_seen_while_output_is_full() {
        // The first flush blocks (the client is not reading yet), so the
        // rest is answered from the buffer without another read.
        let (mut c, tx, task) = start(None);
        let mut req = b"POST /big HTTP/1.1\r\nhost: h\r\n\r\n".repeat(4);
        req.extend_from_slice(b"POST /a HTTP/1.1\r\nhost: h\r\n\r\n");
        c.write_all(&req).await.unwrap();
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        tx.send(true).unwrap();
        let mut out = Vec::new();
        c.read_to_end(&mut out).await.unwrap();
        task.await.unwrap();
        // Answered up to the stop, the last with `connection: close`; the
        // rest were never processed, so the client may retry them.
        let out = String::from_utf8_lossy(&out);
        let answered = out.matches("HTTP/1.1 200").count();
        assert!(
            answered < 5,
            "the stop was not seen until the buffer ran out"
        );
        let last = out.rfind("HTTP/1.1 200").unwrap();
        assert!(
            out[last..].contains("connection: close"),
            "the last answer closes"
        );
        assert_eq!(out.matches("connection: close").count(), 1);
    }
}
