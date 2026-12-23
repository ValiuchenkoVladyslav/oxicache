//! The HTTP/1.1 server under [`crate::http`]: `httparse` for the request
//! head, `Content-Length` and chunked request bodies, keep-alive and
//! pipelining. Only what the HTTP front end needs, not a general server:
//! every response has a `content-length` body, nothing streams, and there
//! is no upgrade, no HTTP/2 and no response trailers.
//!
//! Every complete request in the input is answered before one flush, so a
//! pipelining client gets its responses in one write. This is the protocol
//! only: [`H1`] is a [`Session`] that a worker ([`crate::worker`]) feeds
//! input to and writes the answers of; the worker also does the lingering
//! close.

use std::mem::MaybeUninit;
use std::time::{Duration, Instant};

use bytes::{Buf, Bytes, BytesMut};
use oxicache_core::epoch::Guard;
use oxicache_wire::io::FrameWriter;

use crate::tcp::MAX_OUT;
use crate::worker::{LINGER, Next, Session};

/// Largest request head (and chunked trailer section) accepted.
const MAX_HEAD: usize = 16 << 10;
/// Longest chunk-size line accepted, extensions included.
const MAX_CHUNK_LINE: usize = 1024;
/// hyper's default, so no client that worked before is refused now.
const MAX_HEADERS: usize = 100;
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
    /// Serve a request whose body is all here, and answer it with `answer`.
    fn handle(&self, ctx: u8, body: &[u8], answer: Answer<'_>, guard: &Guard);
    /// Header lines for every response, refusals made here included, each
    /// starting with `\r\n`.
    fn headers(&self) -> &str;
}

/// Where the one answer of a request goes.
pub struct Answer<'a> {
    out: &'a mut FrameWriter,
    reply: Reply,
    headers: &'a str,
}

impl<'a> Answer<'a> {
    /// Answer with `status` and a body of `len` bytes, which the caller
    /// appends to the writer returned; `None` if this request's answer goes
    /// without its body.
    #[inline]
    pub fn begin(self, status: u16, len: usize) -> Option<&'a mut FrameWriter> {
        push_head(self.out, status, len, self.reply, [self.headers, ""]);
        (!self.reply.head).then_some(self.out)
    }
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

/// What the request asks of its response's framing.
#[derive(Clone, Copy)]
struct Reply {
    keep_alive: bool,
    /// HTTP/1.0, which needs an explicit `connection: keep-alive` to stay
    /// open.
    http10: bool,
    /// HEAD: the response goes without its body.
    head: bool,
}

impl Reply {
    /// For a refused request: the connection closes.
    fn closing(head: bool) -> Self {
        Self {
            keep_alive: false,
            http10: false,
            head,
        }
    }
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
fn push(out: &mut FrameWriter, res: Response, r: Reply, headers: &str) {
    push_head(out, res.status, res.body.len(), r, [headers, res.headers]);
    if !r.head {
        out.put_bytes(res.body);
    }
}

/// Queue the head of a response with a body of `len` bytes; `headers` are
/// header lines, each starting with `\r\n`.
#[inline]
fn push_head(out: &mut FrameWriter, status: u16, len: usize, r: Reply, headers: [&str; 2]) {
    let connection: &[u8] = if !r.keep_alive {
        b"\r\nconnection: close"
    } else if r.http10 {
        b"\r\nconnection: keep-alive"
    } else {
        b""
    };
    out.put_slices([
        status_line(status),
        itoa::Buffer::new().format(len).as_bytes(),
        connection,
        headers[0].as_bytes(),
        headers[1].as_bytes(),
        b"\r\n\r\n",
    ]);
}

/// The status line and the start of the `content-length` header.
fn status_line(status: u16) -> &'static [u8] {
    match status {
        200 => b"HTTP/1.1 200 OK\r\ncontent-length: ",
        202 => b"HTTP/1.1 202 Accepted\r\ncontent-length: ",
        400 => b"HTTP/1.1 400 Bad Request\r\ncontent-length: ",
        401 => b"HTTP/1.1 401 Unauthorized\r\ncontent-length: ",
        404 => b"HTTP/1.1 404 Not Found\r\ncontent-length: ",
        405 => b"HTTP/1.1 405 Method Not Allowed\r\ncontent-length: ",
        409 => b"HTTP/1.1 409 Conflict\r\ncontent-length: ",
        412 => b"HTTP/1.1 412 Precondition Failed\r\ncontent-length: ",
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
///
/// A fold without early exit, so the compiler vectorises it: an `any`
/// short-circuits byte by byte, 10-15x slower on a 40-byte trailer line and
/// equal on a 4-byte size line. A message with a control byte is refused,
/// so finishing the line costs nothing on the path that matters.
fn has_ctl(line: &[u8]) -> bool {
    line.iter().fold(false, |bad, &c| {
        bad | ((c < 0x20) & (c != b'\t')) | (c == 0x7f)
    })
}

enum Chunked {
    Need,
    Done,
    Bad(Response),
}

/// Decode chunked framing from `buf` into `c.body`.
fn decode_chunked(buf: &mut &[u8], c: &mut Chunks) -> Chunked {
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
                // The same bound whether the line arrived whole or not, so
                // segmentation never decides; the scan stops past it.
                let Some(eol) = find_crlf(&buf[..buf.len().min(MAX_CHUNK_LINE + 2)]) else {
                    if buf.len() > MAX_CHUNK_LINE + 1 {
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
                    // trailers are not read. The section is bounded the
                    // same whether it arrived whole or not.
                    let start = eol + 2;
                    let section = &buf[start..buf.len().min(start + MAX_HEAD)];
                    let mut at = 0;
                    while let Some(e) = find_crlf(&section[at..]) {
                        let line = &section[at..at + e];
                        at += e + 2;
                        if line.is_empty() {
                            buf.advance(start + at);
                            return Chunked::Done;
                        }
                        if has_ctl(line) || !line.contains(&b':') {
                            return Chunked::Bad(bad(400, "malformed trailer"));
                        }
                    }
                    if buf.len() - start >= MAX_HEAD {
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
    /// Answer without reading a body: the application's answer from the
    /// head, or a refusal, which closes the connection.
    Respond(Response, Reply),
}

#[inline(never)]
fn parse_head<A: App>(buf: &mut &[u8], app: &A) -> Parsed {
    let mut headers = [const { MaybeUninit::uninit() }; MAX_HEADERS];
    let mut req = httparse::Request::new(&mut []);
    let parsed = req.parse_with_uninit_headers(buf, &mut headers);
    // Refusals of a HEAD request go without their body too.
    let head = req.method == Some("HEAD");
    let refuse = |res| Parsed::Respond(res, Reply::closing(head));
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
            // One credential: with two, a proxy that reads the first and
            // this server, which would read another, could disagree on
            // who is asking.
            if authorization.is_some() {
                return refuse(bad(400, "duplicate authorization"));
            }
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

/// What [`next`] did.
enum Step {
    /// Nothing: more input is needed.
    Need,
    /// The application answered a whole request, on `out`.
    Answered { keep_alive: bool },
    /// The request is to be answered with this.
    Respond(Response, Reply),
}

/// Serve the request at the head of `input`; `stopping` closes the
/// connection after its answer.
#[inline]
fn next<A: App>(
    input: &mut &[u8],
    pending: &mut Option<Pending>,
    app: &A,
    stopping: bool,
    out: &mut FrameWriter,
    guard: &Guard,
) -> Step {
    let handle = |ctx, body: &[u8], mut reply: Reply, out: &mut FrameWriter| {
        reply.keep_alive &= !stopping;
        let headers = app.headers();
        let answer = Answer {
            out,
            reply,
            headers,
        };
        app.handle(ctx, body, answer, guard);
        Step::Answered {
            keep_alive: reply.keep_alive,
        }
    };
    let p = match pending {
        Some(p) => p,
        None if input.is_empty() => return Step::Need,
        None => match parse_head(input, app) {
            Parsed::Need => return Step::Need,
            // Most requests arrive whole.
            Parsed::Ready(Pending {
                ctx,
                framing: Framing::Length(l),
                reply,
                ..
            }) if input.len() >= l => {
                let body = &input[..l];
                input.advance(l);
                return handle(ctx, body, reply, out);
            }
            Parsed::Ready(p) => pending.insert(p),
            Parsed::Respond(res, r) => return Step::Respond(res, r),
        },
    };
    let step = match &mut p.framing {
        // The worker keeps what has arrived; `Session::need` tells it how
        // much more to expect.
        Framing::Length(l) if input.len() < *l => None,
        Framing::Length(l) => {
            let body = &input[..*l];
            input.advance(*l);
            Some(handle(p.ctx, body, p.reply, out))
        }
        Framing::Chunked(c) => match decode_chunked(input, c) {
            Chunked::Need => None,
            Chunked::Done => Some(handle(p.ctx, &c.body, p.reply, out)),
            Chunked::Bad(res) => return Step::Respond(res, Reply::closing(p.reply.head)),
        },
    };
    let Some(step) = step else {
        if std::mem::take(&mut p.expect_continue) {
            out.put_slice(CONTINUE);
        }
        return Step::Need;
    };
    *pending = None;
    step
}

/// One HTTP/1.1 connection, serving `A`.
///
/// Until the first request that is authenticated, whose response does not ask
/// to close ([`Response`]), every wait is bounded by the first deadline
/// as well, so a peer that never authenticates holds its slot no longer
/// than on the TCP front end. `idle`, if set, bounds the wait for each
/// request head (counted from the end of the previous response's flush),
/// each read of a body, and each flush.
pub struct H1<A> {
    app: A,
    idle: Option<Duration>,
    first: Option<Instant>,
    pending: Option<Pending>,
    /// The server is stopping: the next answer closes.
    stopping: bool,
    /// Something was answered, or a body is being read: the wait for input
    /// starts again when it next starts.
    refresh: bool,
    deadline: Option<Instant>,
}

impl<A: App> H1<A> {
    pub fn new(app: A, idle: Option<Duration>, first: Instant) -> Self {
        Self {
            app,
            idle,
            first: Some(first),
            pending: None,
            stopping: false,
            refresh: false,
            deadline: until(Instant::now(), idle, Some(first)),
        }
    }
}

impl<A: App + Send> Session for H1<A> {
    /// Answer the complete requests in `input`, up to [`MAX_OUT`] of
    /// responses at a time.
    fn serve(&mut self, input: &[u8], out: &mut FrameWriter, guard: &Guard) -> (usize, Next) {
        let mut rest = input;
        let (mut close, mut answered) = (false, false);
        let stopping = self.stopping;
        while !close && out.len() < MAX_OUT {
            let pending = &mut self.pending;
            // What does not ask to close was answered to an authenticated
            // request, whose own `connection: close` does not count here.
            match next(&mut rest, pending, &self.app, stopping, out, guard) {
                Step::Need => break,
                Step::Answered { keep_alive } => {
                    self.first = None;
                    close = !keep_alive;
                }
                Step::Respond(res, mut r) => {
                    if !res.close {
                        self.first = None;
                    }
                    r.keep_alive &= !res.close && !stopping;
                    close = !r.keep_alive;
                    push(out, res, r, self.app.headers());
                }
            }
            answered = true;
        }
        // Only an authenticated head gets its body read.
        if self.pending.is_some() {
            self.first = None;
        }
        self.refresh |= answered || self.pending.is_some();
        let next = if close {
            Next::Close
        } else if out.len() >= MAX_OUT {
            Next::Full
        } else {
            Next::Read
        };
        (input.len() - rest.len(), next)
    }

    fn need(&self, _: &[u8]) -> Option<usize> {
        match &self.pending {
            Some(Pending {
                framing: Framing::Length(l),
                ..
            }) => Some(*l),
            _ => None,
        }
    }

    /// The wait for the next head counts from the end of the flush; a body
    /// read, from the last read.
    fn read_deadline(&mut self, now: Instant) -> Option<Instant> {
        if std::mem::take(&mut self.refresh) {
            self.deadline = until(now, self.idle, self.first);
        }
        self.deadline
    }

    /// Without an idle timeout, the last flush is still bounded.
    fn flush_deadline(&self, now: Instant, closing: bool) -> Option<Instant> {
        until(now, self.idle.or(closing.then_some(LINGER)), self.first)
    }

    /// A request that arrives with the stop is answered with
    /// `connection: close`; an idle connection closes.
    fn stop(&mut self) {
        self.stopping = true;
    }

    fn idle_close(&self) -> bool {
        self.stopping && self.pending.is_none()
    }

    fn lingers(&self) -> bool {
        true
    }
}

/// `now + idle`, but no later than `cap`; `None` for no deadline. An idle
/// timeout too far away to represent is none.
fn until(now: Instant, idle: Option<Duration>, cap: Option<Instant>) -> Option<Instant> {
    match (idle.and_then(|d| now.checked_add(d)), cap) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::LazyLock;

    use super::*;
    use crate::worker::{FrontId, NewConn, Workers, front_id};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::UnixStream;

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

        fn headers(&self) -> &str {
            ""
        }

        fn handle(&self, ctx: u8, body: &[u8], answer: Answer<'_>, _: &Guard) {
            if let Some(out) = answer.begin(200, 1 + body.len()) {
                out.put_slice(&[ctx]);
                out.put_slice(body);
            }
        }
    }

    /// Workers of the tests' own; each connection gets a front end id of
    /// its own, so a stop reaches only it.
    static WORKERS: LazyLock<Workers> = LazyLock::new(Workers::new);

    /// The client's end of a connection served by [`H1`] over `Echo`, and
    /// the id to stop it with.
    fn start(idle: Option<Duration>) -> (UnixStream, FrontId) {
        start_with(idle, Duration::from_secs(3600))
    }

    fn start_with(idle: Option<Duration>, first: Duration) -> (UnixStream, FrontId) {
        let (client, server) = std::os::unix::net::UnixStream::pair().unwrap();
        let front = front_id();
        let first = Instant::now() + first;
        WORKERS.adopt(NewConn {
            fd: server.into(),
            front,
            tls: None,
            session: Box::new(H1::new(Echo, idle, first)),
        });
        client.set_nonblocking(true).unwrap();
        (UnixStream::from_std(client).unwrap(), front)
    }

    /// Read until the server closes, which must be within `limit`.
    async fn rest(c: &mut UnixStream, limit: Duration) -> Vec<u8> {
        let mut out = Vec::new();
        tokio::time::timeout(limit, c.read_to_end(&mut out))
            .await
            .expect("closed by the server")
            .unwrap();
        out
    }

    /// Send `req`, then read until the server closes.
    async fn exchange(req: &[u8]) -> String {
        let (mut c, _) = start(None);
        c.write_all(req).await.unwrap();
        c.shutdown().await.unwrap();
        String::from_utf8_lossy(&rest(&mut c, Duration::from_secs(5)).await).into_owned()
    }

    /// Read exactly `want` from `c`.
    async fn expect(c: &mut UnixStream, want: &[u8]) {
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
            (
                b"POST /a HTTP/1.1\r\nhost: h\r\nauthorization: Bearer a\r\nAuthorization: Bearer b\r\n\r\n",
                "400 Bad Request\r\ncontent-length: 23\r\nconnection: close\r\n\r\nduplicate authorization",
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

    /// Decode a chunked body `req` whole in one read, or a byte at a time.
    fn decode(req: &[u8], dribble: bool) -> Result<Vec<u8>, u16> {
        let mut c = Chunks {
            body: BytesMut::new(),
            limit: 64,
            left: None,
        };
        let ends = if dribble {
            1..=req.len()
        } else {
            req.len()..=req.len()
        };
        let mut at = 0;
        for end in ends {
            let mut buf = &req[at..end];
            let before = buf.len();
            let r = decode_chunked(&mut buf, &mut c);
            at += before - buf.len();
            match r {
                Chunked::Need => {}
                Chunked::Done => return Ok(c.body.to_vec()),
                Chunked::Bad(res) => return Err(res.status),
            }
        }
        panic!("incomplete");
    }

    /// A chunk-size line over [`MAX_CHUNK_LINE`] is refused however it
    /// arrives.
    #[test]
    fn long_chunk_lines_are_refused_however_they_arrive() {
        let body = |line: &[u8]| [line, b"\r\nab\r\n0\r\n\r\n"].concat();
        let mut fits = b"2;".to_vec();
        fits.resize(MAX_CHUNK_LINE, b'x');
        let mut long = fits.clone();
        long.push(b'x');
        for dribble in [false, true] {
            assert_eq!(
                decode(&body(&fits), dribble),
                Ok(b"ab".to_vec()),
                "{dribble}"
            );
            assert_eq!(decode(&body(&long), dribble), Err(400), "{dribble}");
        }
    }

    /// A trailer section over [`MAX_HEAD`], final CRLF included, is refused
    /// however it arrives.
    #[test]
    fn long_trailers_are_refused_however_they_arrive() {
        let body = |len: usize| {
            let mut t = b"2\r\nab\r\n0\r\nx: ".to_vec();
            let start = t.len() - 3;
            t.resize(start + len - 4, b'y');
            t.extend_from_slice(b"\r\n\r\n");
            t
        };
        for dribble in [false, true] {
            assert_eq!(
                decode(&body(MAX_HEAD), dribble),
                Ok(b"ab".to_vec()),
                "{dribble}"
            );
            assert_eq!(decode(&body(MAX_HEAD + 1), dribble), Err(431), "{dribble}");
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
        let (mut c, _) = start(None);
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

    #[tokio::test]
    async fn idle_timeout_bounds_a_partial_head_and_a_stalled_body() {
        let idle = Duration::from_millis(300);
        for req in [
            &b"POST /a HTTP/1.1\r\nhost: h\r\n"[..],
            b"POST /a HTTP/1.1\r\nhost: h\r\ncontent-length: 5\r\n\r\nab",
        ] {
            let (mut c, _) = start(Some(idle));
            let begin = Instant::now();
            c.write_all(req).await.unwrap();
            // Nothing was answered: closed without a response, or lingering.
            assert!(rest(&mut c, idle * 5).await.is_empty());
            assert!(begin.elapsed() >= idle - Duration::from_millis(50));
        }
    }

    #[tokio::test]
    async fn stop_finishes_the_request_in_progress() {
        let (mut c, front) = start(None);
        c.write_all(b"POST /a HTTP/1.1\r\nhost: h\r\ncontent-length: 2\r\n\r\nh")
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        WORKERS.stop(front);
        tokio::time::sleep(Duration::from_millis(50)).await;
        c.write_all(b"i").await.unwrap();
        let out = rest(&mut c, Duration::from_secs(5)).await;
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
        let (mut c, _) = start(None);
        c.write_all(b"POST /early HTTP/1.1\r\nhost: h\r\ncontent-length: 1000000\r\n\r\n")
            .await
            .unwrap();
        c.write_all(&vec![b'x'; 1_000_000]).await.unwrap();
        c.shutdown().await.unwrap();
        let out = rest(&mut c, Duration::from_secs(5)).await;
        assert!(String::from_utf8_lossy(&out).starts_with("HTTP/1.1 404 "));
    }

    #[tokio::test]
    async fn output_past_the_cap_arrives_whole_and_in_order() {
        let (mut c, _) = start(None);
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

    #[tokio::test]
    async fn a_peer_that_never_reads_is_cut_at_the_idle_timeout() {
        let idle = Duration::from_millis(300);
        let (mut c, _) = start(Some(idle));
        c.write_all(&b"POST /big HTTP/1.1\r\nhost: h\r\n\r\n".repeat(4))
            .await
            .unwrap();
        tokio::time::sleep(idle * 3).await;
        // What the socket buffer took before the flush was given up.
        let got = rest(&mut c, Duration::from_secs(5)).await;
        assert!(
            got.len() < 4 * BIG,
            "closed though its responses were never read"
        );
    }

    #[tokio::test]
    async fn an_unauthenticated_peer_is_cut_at_the_first_deadline() {
        let first = Duration::from_millis(300);
        // No idle timeout at all: the first deadline still applies...
        let (mut c, _) = start_with(None, first);
        c.write_all(b"POST /a HTTP/1.1\r\n").await.unwrap();
        assert!(rest(&mut c, first * 5).await.is_empty());
        // ...until a response keeps the connection open.
        let (mut c, _) = start_with(None, first);
        for _ in 0..2 {
            c.write_all(b"POST /a HTTP/1.1\r\nhost: h\r\n\r\n")
                .await
                .unwrap();
            expect(&mut c, b"HTTP/1.1 200 OK\r\ncontent-length: 1\r\n\r\n\x02").await;
            tokio::time::sleep(first * 2).await;
        }
    }

    #[tokio::test]
    async fn an_authenticated_body_is_not_held_to_the_first_deadline() {
        let first = Duration::from_millis(300);
        let (mut c, _) = start_with(Some(Duration::from_secs(300)), first);
        c.write_all(b"POST /a HTTP/1.1\r\nhost: h\r\ncontent-length: 2\r\n\r\nh")
            .await
            .unwrap();
        tokio::time::sleep(first * 2).await;
        c.write_all(b"i").await.unwrap();
        expect(
            &mut c,
            b"HTTP/1.1 200 OK\r\ncontent-length: 3\r\n\r\n\x02hi",
        )
        .await;
    }

    #[tokio::test]
    async fn an_authenticated_last_answer_is_not_held_to_the_first_deadline() {
        let first = Duration::from_millis(300);
        let (mut c, _) = start_with(Some(Duration::from_secs(300)), first);
        c.write_all(b"POST /big HTTP/1.1\r\nhost: h\r\nconnection: close\r\n\r\n")
            .await
            .unwrap();
        // The answer does not fit the socket's buffer: the rest waits.
        tokio::time::sleep(first * 2).await;
        let out = rest(&mut c, Duration::from_secs(5)).await;
        assert!(out.len() > BIG, "{}", out.len());
    }

    #[tokio::test]
    async fn the_wait_for_a_request_counts_from_the_end_of_the_flush() {
        let idle = Duration::from_millis(1000);
        let (mut c, _) = start(Some(idle));
        c.write_all(b"POST /big HTTP/1.1\r\nhost: h\r\n\r\n")
            .await
            .unwrap();
        // A slow reader: the flush takes 0.8 s of the 1...
        tokio::time::sleep(idle * 4 / 5).await;
        let mut buf = vec![0; BIG + 64];
        let head = format!("HTTP/1.1 200 OK\r\ncontent-length: {BIG}\r\n\r\n");
        c.read_exact(&mut buf[..head.len() + BIG]).await.unwrap();
        // ...and the next request, 0.4 s later, is still answered.
        tokio::time::sleep(idle * 2 / 5).await;
        c.write_all(b"POST /a HTTP/1.1\r\nhost: h\r\n\r\n")
            .await
            .unwrap();
        expect(&mut c, b"HTTP/1.1 200 OK\r\ncontent-length: 1\r\n\r\n\x02").await;
    }

    #[tokio::test]
    async fn stop_is_seen_while_output_is_full() {
        // The first flush blocks (the client is not reading yet), so the
        // rest is answered from the buffer without another read.
        let (mut c, front) = start(None);
        let mut req = b"POST /big HTTP/1.1\r\nhost: h\r\n\r\n".repeat(4);
        req.extend_from_slice(b"POST /a HTTP/1.1\r\nhost: h\r\n\r\n");
        c.write_all(&req).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        WORKERS.stop(front);
        tokio::time::sleep(Duration::from_millis(50)).await;
        let out = rest(&mut c, Duration::from_secs(5)).await;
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
