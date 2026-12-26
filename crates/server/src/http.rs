//! HTTP front end: the same binary protocol as [`tcp`], one
//! request per HTTP exchange instead of one per frame. The op is the path,
//! the request body is the frame body, the response body is the frame body,
//! and the frame status maps onto the HTTP status. Nothing is JSON.
//!
//! ```text
//! POST /get    body: key                 -> 200, body: value | 404, empty
//! POST /set    body: u32 klen, key, value -> 200, empty
//! POST /setex  body: u64 ttl_ms, u32 klen, key, value -> 200, empty
//! POST /setxf  body: u64 ttl_ms, u32 early_ms, u32 klen, key, value -> 200, empty
//! POST /del    body: key                 -> 200 (deleted) | 404, empty
//! POST /getdel body: key                 -> 200, body: value (deleted) | 404, empty
//! POST /expire body: u64 ttl_ms, key     -> 200 | 404, empty
//! POST /persist body: key                -> 200 | 404, empty
//! POST /ttl    body: key                 -> 200, body: u64 ttl_ms (0: none) | 404, empty
//! POST /take   body: u32 count, count × (u32 capacity, u64 refill_us, u32 klen, key)
//!              -> 200, body: u64 retry_us, u32 refused_by, count × u32 remaining
//! POST /incr   body: i64 delta, u64 ttl_ms, key -> 200, body: i64 sum
//! POST /decr   body: i64 delta, u64 ttl_ms, key -> 200, body: i64 difference
//! POST /leaseget body: u32 lease_ms, key  -> 200, body: value | 202, body: u64 token
//!                                            | 409, body: u32 wait_ms | 404, empty
//! POST /leaseset body: u64 token, u64 ttl_ms, u32 early_ms, u32 klen, key, value
//!                                         -> 200, empty | 404, empty (lease gone)
//! POST /add    body: u64 ttl_ms, u32 early_ms, u32 klen, key, value
//!                                         -> 200, empty (stored) | 412, empty (exists)
//! POST /batch  body: items               -> 200, body: replies
//! POST /ping                             -> 200, empty
//! GET  /health                           -> 200, empty (no authentication)
//! GET  /metrics                          -> 200, body: Prometheus text
//! GET  /hotkeys                          -> 200, body: the hottest keys, as text (see [`hot`])
//!
//! 400 bad request | 401 unauthorized | 404 unknown path | 405 wrong method
//! 413 too large   (the body is a UTF-8 message, as on TCP)
//!
//! A missing key and an unknown path are both 404; only the latter has a
//! body.
//! ```
//!
//! Every response says which server gave it, in
//! `Oxicache-Server: name=<name>; zone=<zone>; instance=<16 hex digits>`, so
//! that a client whose list of servers is out of date does not take another
//! server's answer for the one it asked.
//!
//! Every request except `/health` must carry
//! `Authorization: Bearer <token>`. HTTP/1.1 only, keep-alive on; there is
//! no CORS handling.

use std::cell::RefCell;
use std::time::Instant;

use bytes::Bytes;
use oxicache_core::epoch::Guard;
use oxicache_core::{Vacant, Value};
use oxicache_wire::io::{FrameWriter, INLINE_BODY};
use oxicache_wire::{HEADER_LEN, Op, Status};

use crate::h1::{self, Answer, H1, Head, Method, Response, Verdict};
use crate::hot;
use crate::tcp::{self, MAX_FRAME, MAX_RESPONSE, Shared, Slot};
use crate::worker::{Session, Warm};

/// The same hard cap as AUTH on TCP (`first`), over the TLS handshake and
/// the first request together: a peer that never authenticates does not
/// get to sit on a slot.
pub(crate) fn session(slot: Slot, first: Instant) -> Box<dyn Session> {
    let idle = slot.idle_timeout;
    Box::new(H1::new(Api(slot), idle, first))
}

/// The HTTP API over [`h1`]: routing, authentication and the mapping
/// between frame statuses and HTTP statuses.
struct Api(Slot);

impl h1::App for Api {
    fn head(&self, h: &Head<'_>) -> Verdict {
        let Shared {
            cache,
            token,
            limit,
            metrics,
            ..
        } = &*self.0;
        // `None` is a report, read with GET; every op is a POST.
        let op = match h.path {
            // HEAD too: load balancers check with it.
            "/health" => {
                return Verdict::Respond(match h.method {
                    Method::Get | Method::Head => Response::new(200, Bytes::new(), true),
                    _ => Response::new(405, "use GET", true).with_headers("\r\nallow: GET, HEAD"),
                });
            }
            "/metrics" | "/hotkeys" => None,
            "/get" => Some(Op::Get),
            "/set" => Some(Op::Set),
            "/setex" => Some(Op::SetEx),
            "/setxf" => Some(Op::SetXf),
            "/del" => Some(Op::Del),
            "/getdel" => Some(Op::GetDel),
            "/leaseget" => Some(Op::LeaseGet),
            "/leaseset" => Some(Op::LeaseSet),
            "/add" => Some(Op::Add),
            "/expire" => Some(Op::Expire),
            "/persist" => Some(Op::Persist),
            "/ttl" => Some(Op::Ttl),
            "/take" => Some(Op::Take),
            "/incr" => Some(Op::Incr),
            "/decr" => Some(Op::Decr),
            "/batch" => Some(Op::Batch),
            "/ping" => Some(Op::Ping),
            p => return Verdict::Respond(Response::new(404, format!("unknown path {p}"), true)),
        };
        let wrong_method = match op {
            None => (h.method != Method::Get).then_some(("use GET", "\r\nallow: GET")),
            Some(_) => (h.method != Method::Post).then_some(("use POST", "\r\nallow: POST")),
        };
        if let Some((msg, allow)) = wrong_method {
            return Verdict::Respond(Response::new(405, msg, true).with_headers(allow));
        }
        let authorized = h
            .authorization
            // The scheme is case-insensitive (RFC 9110, section 11.1).
            .and_then(|v| {
                let (scheme, token) = v.split_at_checked(7)?;
                scheme.eq_ignore_ascii_case(b"Bearer ").then_some(token)
            })
            .is_some_and(|t| tcp::ct_eq(token, t));
        if !authorized {
            metrics
                .auth_failures
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return Verdict::Respond(
                Response::new(401, "auth required", true)
                    .with_headers("\r\nwww-authenticate: Bearer"),
            );
        }
        match op {
            Some(op) => Verdict::Body {
                limit: MAX_FRAME,
                ctx: op as u8,
            },
            None => {
                Verdict::Respond(if h.path == "/hotkeys" {
                    Response::new(200, metrics.hot.render(), false)
                } else {
                    // Prometheus takes no answer that does not say its format,
                    // from version 3 on.
                    Response::new(200, metrics.render(cache, limit), false)
                        .with_headers("\r\ncontent-type: text/plain; version=0.0.4")
                })
            }
        }
    }

    #[inline]
    fn handle(&self, op: u8, body: &[u8], answer: Answer<'_>, guard: &Guard) {
        if hot::due() {
            self.0.metrics.hot.sample_request(op, body);
        }
        if op == Op::Get as u8 {
            self.get(body, answer, guard)
        } else {
            self.other(op, body, answer, guard)
        }
    }

    fn vacant(&self, op: u8, body: &[u8], len: usize) -> Option<(usize, Vacant)> {
        tcp::vacant(op, body, len, &self.0.cache)
    }

    fn filled(&self, v: Vacant, answer: Answer<'_>) {
        framed(answer, |out| {
            tcp::insert(v, &self.0.cache, &self.0.metrics, out)
        });
    }

    fn id(&self) -> u64 {
        self.0.id()
    }

    fn warm<'a>(&'a self, op: u8, body: &'a [u8], warm: &mut Warm<'a>) {
        tcp::warm_op(op, body, &self.0.cache, warm)
    }

    fn headers(&self) -> &str {
        &self.0.server_header
    }
}

/// The capacity [`ANSWER`]'s buffer starts with.
const FRAME: usize = 256;

thread_local! {
    /// Where answers other than a GET's are made. One that is not short
    /// leaves with the buffer, so that this keeps little.
    static ANSWER: RefCell<FrameWriter> =
        RefCell::new(FrameWriter::unallocated(FRAME, INLINE_BODY));
}

impl Api {
    /// Serve a GET as [`tcp::dispatch`] would, its value going straight to
    /// where it is sent from.
    #[inline]
    fn get(&self, key: &[u8], answer: Answer<'_>, guard: &Guard) {
        let Some(e) = self.0.cache.get_in(key, guard) else {
            answer.begin(404, 0);
            return;
        };
        match e.value() {
            Value::Bytes(v) if v.len() <= MAX_RESPONSE => {
                if let Some(out) = answer.begin(200, v.len()) {
                    tcp::value_bytes(&e, v, out);
                }
            }
            Value::Number(n) => answer.copy(200, &n),
            Value::Bytes(v) => answer.copy(413, tcp::over_limit(v.len()).as_bytes()),
        }
    }

    /// Serve any other op.
    #[inline(never)]
    fn other(&self, op: u8, body: &[u8], answer: Answer<'_>, guard: &Guard) {
        framed(answer, |out| {
            tcp::dispatch(op, body, &self.0.cache, &self.0.metrics, out, guard)
        });
    }
}

/// Answer with the frame that `make` appends to what it is given: made first,
/// since the length of its body goes before it.
#[inline(always)]
fn framed(answer: Answer<'_>, make: impl FnOnce(&mut FrameWriter)) {
    ANSWER.with_borrow_mut(|frame| {
        make(frame);
        let mut slices = frame.slices();
        let first = slices.next().expect("a frame");
        if slices.next().is_none() && first.len() < INLINE_BODY {
            answer.copy(code(first[0]), &first[HEADER_LEN..]);
            drop(slices);
            frame.advance(frame.len());
        } else {
            // Handed over, not copied, the frame's header stripped.
            drop(slices);
            let (status, body) = frame.take_frame();
            if let Some(out) = answer.begin(code(status), body.len()) {
                out.put_bytes(body);
            }
            // What is left of its buffer is shared with the body.
            *frame = FrameWriter::unallocated(FRAME, INLINE_BODY);
        }
    });
}

/// The HTTP status of a frame's.
#[inline]
fn code(status: u8) -> u16 {
    match Status::from_u8(status) {
        Some(Status::Ok) => 200,
        Some(Status::NotFound) => 404,
        Some(Status::Lease) => 202,
        Some(Status::Retry) => 409,
        Some(Status::Exists) => 412,
        Some(Status::BadRequest) => 400,
        Some(Status::TooLarge) => 413,
        Some(Status::Unauthorized) => 401,
        // The path already selected a known op, so this cannot happen.
        Some(Status::UnknownOp) | None => 500,
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;
    use std::sync::Arc;
    use std::time::Duration;

    use oxicache_core::Cache;
    use oxicache_wire as wire;

    use super::*;
    use crate::tcp::{Options, Running, Server};
    use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
    use tokio::net::TcpStream;

    fn opts() -> Options {
        Options::new(b"s3cret".to_vec())
    }

    fn server() -> Running {
        server_with(opts())
    }

    fn server_with(opts: Options) -> Running {
        serve(&Arc::new(Cache::for_tests(1 << 20, 1)), opts)
    }

    /// A server of `cache` on a port of its own.
    fn serve(cache: &Arc<Cache>, opts: Options) -> Running {
        Server::bind_http("127.0.0.1:0".parse().unwrap(), cache.clone(), opts)
            .unwrap()
            .start()
    }

    /// The TCP front end of `cache`, on a port of its own.
    fn serve_tcp(cache: &Arc<Cache>, opts: Options) -> Running {
        Server::bind("127.0.0.1:0".parse().unwrap(), cache.clone(), opts)
            .unwrap()
            .start()
    }

    const AUTH: [(&str, &str); 1] = [("Authorization", "Bearer s3cret")];

    /// Minimal HTTP/1.1 client: one request on `c`, returns status and body.
    async fn call<S: AsyncRead + AsyncWrite + Unpin>(
        c: &mut S,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: &[u8],
    ) -> (u16, Vec<u8>) {
        let mut req = format!("{method} {path} HTTP/1.1\r\nHost: x\r\n");
        for (k, v) in headers {
            req.push_str(&format!("{k}: {v}\r\n"));
        }
        req.push_str(&format!("Content-Length: {}\r\n\r\n", body.len()));
        c.write_all(req.as_bytes()).await.unwrap();
        c.write_all(body).await.unwrap();
        // A TLS stream may keep a write's last records until flushed.
        c.flush().await.unwrap();
        let mut buf = Vec::new();
        let head_end = loop {
            let mut chunk = [0u8; 4096];
            let n = c.read(&mut chunk).await.unwrap();
            assert!(n > 0, "connection closed before a response");
            buf.extend_from_slice(&chunk[..n]);
            if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break i + 4;
            }
        };
        let head = String::from_utf8(buf[..head_end].to_vec()).unwrap();
        let status: u16 = head.split_whitespace().nth(1).unwrap().parse().unwrap();
        let len: usize = head
            .lines()
            .find_map(|l| {
                l.to_ascii_lowercase()
                    .strip_prefix("content-length: ")
                    .map(String::from)
            })
            .map_or(0, |v| v.trim().parse().unwrap());
        let mut body = buf[head_end..].to_vec();
        while body.len() < len {
            let mut chunk = vec![0u8; len - body.len()];
            let n = c.read(&mut chunk).await.unwrap();
            assert!(n > 0);
            body.extend_from_slice(&chunk[..n]);
        }
        assert_eq!(body.len(), len);
        (status, body)
    }

    async fn connect(s: &Server) -> TcpStream {
        TcpStream::connect(s.local_addr()).await.unwrap()
    }

    /// What is still to come on `c`, which the server must close within
    /// `limit`.
    async fn rest(c: &mut TcpStream, limit: Duration) -> Vec<u8> {
        let mut rest = Vec::new();
        tokio::time::timeout(limit, c.read_to_end(&mut rest))
            .await
            .expect("closed by the server")
            .unwrap();
        rest
    }

    #[tokio::test]
    async fn roundtrip_on_one_keepalive_connection() {
        let s = server();
        let mut c = connect(&s).await;
        let (st, body) = call(&mut c, "GET", "/health", &[], b"").await;
        assert_eq!((st, body.len()), (200, 0));
        // `/health` closed that one; the token keeps the next one open.
        let mut c = connect(&s).await;
        let set = wire::encode_set(b"k", b"v");
        let (st, body) = call(&mut c, "POST", "/set", &AUTH, &set).await;
        assert_eq!((st, body.len()), (200, 0));
        let (st, body) = call(&mut c, "POST", "/get", &AUTH, b"k").await;
        assert_eq!((st, &body[..]), (200, &b"v"[..]));
        // A missing key is 404 with no body, on the same connection.
        let (st, body) = call(&mut c, "POST", "/get", &AUTH, b"x").await;
        assert_eq!((st, body.len()), (404, 0));
        let mut b = wire::BatchEncoder::new();
        b.get(b"k");
        b.del(b"k");
        b.del(b"k");
        let (st, body) = call(&mut c, "POST", "/batch", &AUTH, &b.finish()).await;
        assert_eq!(st, 200);
        let replies = wire::decode_replies(body.into()).unwrap();
        assert_eq!(replies.len(), 3);
        assert_eq!(
            (replies[0].0, &replies[0].1[..]),
            (Status::Ok as u8, &b"v"[..])
        );
        assert_eq!(replies[1], (Status::Ok as u8, Bytes::new()));
        assert_eq!(replies[2], (Status::NotFound as u8, Bytes::new()));
        let (st, body) = call(&mut c, "POST", "/del", &AUTH, b"k").await;
        assert_eq!((st, body.len()), (404, 0));
    }

    /// On every answer, whether the API or the HTTP server under it made it.
    #[tokio::test]
    async fn every_response_names_the_server() {
        let opts = opts().identity("cache-0", "eu-1a");
        let instance = opts.identity.instance;
        let want =
            format!("\r\noxicache-server: name=cache-0; zone=eu-1a; instance={instance:016x}\r\n");
        let s = server_with(opts);
        let auth = "authorization: Bearer s3cret\r\n";
        for (status, req) in [
            (
                200,
                format!("POST /ping HTTP/1.1\r\nhost: h\r\n{auth}connection: close\r\n\r\n"),
            ),
            (
                404,
                format!(
                    "POST /get HTTP/1.1\r\nhost: h\r\n{auth}connection: close\r\ncontent-length: 1\r\n\r\nk"
                ),
            ),
            (200, "GET /health HTTP/1.1\r\nhost: h\r\n\r\n".into()),
            (200, "HEAD /health HTTP/1.1\r\nhost: h\r\n\r\n".into()),
            (405, "POST /health HTTP/1.1\r\nhost: h\r\n\r\n".into()),
            (401, "POST /ping HTTP/1.1\r\nhost: h\r\n\r\n".into()),
            (404, "GET /nope HTTP/1.1\r\nhost: h\r\n\r\n".into()),
            (405, "GET /get HTTP/1.1\r\nhost: h\r\n\r\n".into()),
            (400, "GET /health HTTP/1.1\r\n\r\n".into()),
            (
                501,
                "POST /ping HTTP/1.1\r\nhost: h\r\ntransfer-encoding: gzip\r\n\r\n".into(),
            ),
        ] {
            let mut c = connect(&s).await;
            c.write_all(req.as_bytes()).await.unwrap();
            let mut raw = String::new();
            c.read_to_string(&mut raw).await.unwrap();
            assert!(
                raw.starts_with(&format!("HTTP/1.1 {status} ")),
                "{req}: {raw}"
            );
            assert_eq!(raw.matches(&want).count(), 1, "{req}: {raw}");
        }
    }

    #[tokio::test]
    async fn set_ex_path_takes_a_ttl() {
        let cache = Arc::new(Cache::for_tests(1 << 20, 1));
        let s = serve(&cache, opts());
        let mut c = connect(&s).await;
        let set = wire::encode_set_ex(b"t", b"v", 60_000);
        let (st, body) = call(&mut c, "POST", "/setex", &AUTH, &set).await;
        assert_eq!((st, body.len()), (200, 0));
        let (st, body) = call(&mut c, "POST", "/get", &AUTH, b"t").await;
        assert_eq!((st, &body[..]), (200, &b"v"[..]));
        assert!(cache.get(b"t").unwrap().deadline() > 0);
        cache.advance(61_000);
        let (st, body) = call(&mut c, "POST", "/get", &AUTH, b"t").await;
        assert_eq!((st, body.len()), (404, 0));
        let (st, _) = call(&mut c, "POST", "/setex", &AUTH, &[0; 3]).await;
        assert_eq!(st, 400);
    }

    #[tokio::test]
    async fn set_xf_path_takes_a_ttl_and_a_window() {
        let cache = Arc::new(Cache::for_tests(1 << 20, 1));
        let s = serve(&cache, opts());
        let mut c = connect(&s).await;
        let set = wire::encode_set_xf(b"t", b"v", 60_000, 1_000);
        let (st, body) = call(&mut c, "POST", "/setxf", &AUTH, &set).await;
        assert_eq!((st, body.len()), (200, 0));
        let (st, body) = call(&mut c, "POST", "/get", &AUTH, b"t").await;
        assert_eq!((st, &body[..]), (200, &b"v"[..]));
        let e = cache.get(b"t").unwrap();
        assert!(e.deadline() > 0 && e.early() > 0);
        let (st, _) = call(&mut c, "POST", "/setxf", &AUTH, &[0; 3]).await;
        assert_eq!(st, 400);
    }

    #[tokio::test]
    async fn lease_paths_answer_202_and_409() {
        let s = server();
        let mut c = connect(&s).await;
        let get = wire::encode_lease_get(b"k", 10_000);
        let (st, token) = call(&mut c, "POST", "/leaseget", &AUTH, &get).await;
        assert_eq!(st, 202);
        let token = wire::lease_token(&token).unwrap();
        let (st, wait) = call(&mut c, "POST", "/leaseget", &AUTH, &get).await;
        assert_eq!(st, 409);
        assert!(wire::retry_ms(&wait).unwrap() >= 1);
        let set = wire::encode_lease_set(b"k", b"v", token, 0, 0);
        assert_eq!(call(&mut c, "POST", "/leaseset", &AUTH, &set).await.0, 200);
        let (st, body) = call(&mut c, "POST", "/leaseset", &AUTH, &set).await;
        assert_eq!((st, &body[..]), (404, &b""[..]));
        let (st, body) = call(&mut c, "POST", "/leaseget", &AUTH, &get).await;
        assert_eq!((st, &body[..]), (200, &b"v"[..]));
    }

    #[tokio::test]
    async fn ttl_paths() {
        let s = server();
        let mut c = connect(&s).await;
        let expire = wire::encode_expire(b"k", 30_000);
        assert_eq!(call(&mut c, "POST", "/expire", &AUTH, &expire).await.0, 404);
        assert_eq!(call(&mut c, "POST", "/ttl", &AUTH, b"k").await.0, 404);
        let set = wire::encode_set(b"k", b"v");
        assert_eq!(call(&mut c, "POST", "/set", &AUTH, &set).await.0, 200);
        let (st, body) = call(&mut c, "POST", "/expire", &AUTH, &expire).await;
        assert_eq!((st, body.len()), (200, 0));
        let (st, body) = call(&mut c, "POST", "/ttl", &AUTH, b"k").await;
        assert_eq!(st, 200);
        let left = wire::ttl_ms(&body).unwrap();
        assert!((29_000..=30_000).contains(&left), "{left}");
        let (st, body) = call(&mut c, "POST", "/persist", &AUTH, b"k").await;
        assert_eq!((st, body.len()), (200, 0));
        let (st, body) = call(&mut c, "POST", "/ttl", &AUTH, b"k").await;
        assert_eq!((st, wire::ttl_ms(&body)), (200, Ok(0)));
        assert_eq!(call(&mut c, "POST", "/expire", &AUTH, &[0; 3]).await.0, 400);
    }

    #[tokio::test]
    async fn take_path() {
        let s = server();
        let mut c = connect(&s).await;
        let body = wire::encode_take([wire::Bucket {
            key: b"b",
            capacity: 1,
            refill_us: 60_000_000,
        }]);
        // Refused or not, it is an answer.
        for allowed in [true, false] {
            let (st, body) = call(&mut c, "POST", "/take", &AUTH, &body).await;
            assert_eq!(st, 200);
            let r = wire::take_reply(&body, 1).unwrap();
            assert_eq!((r.retry_us == 0, r.remaining), (allowed, vec![0]));
        }
        assert_eq!(call(&mut c, "POST", "/take", &AUTH, &[0; 3]).await.0, 400);
    }

    #[tokio::test]
    async fn incr_and_decr_paths() {
        let s = server();
        let mut c = connect(&s).await;
        for (path, n) in [("/incr", 3), ("/incr", 6), ("/decr", 3), ("/decr", 0)] {
            let body = wire::encode_incr(b"n", 3, 0);
            let (st, body) = call(&mut c, "POST", path, &AUTH, &body).await;
            assert_eq!((st, wire::incr_value(&body)), (200, Ok(n)));
        }
        assert_eq!(call(&mut c, "POST", "/incr", &AUTH, &[0; 3]).await.0, 400);
    }

    #[tokio::test]
    async fn add_path_answers_412_when_the_key_is_cached() {
        let s = server();
        let mut c = connect(&s).await;
        let add = wire::encode_set_xf(b"lock", b"me", 30_000, 0);
        let (st, body) = call(&mut c, "POST", "/add", &AUTH, &add).await;
        assert_eq!((st, body.len()), (200, 0));
        let other = wire::encode_set_xf(b"lock", b"you", 30_000, 0);
        let (st, body) = call(&mut c, "POST", "/add", &AUTH, &other).await;
        assert_eq!((st, body.len()), (412, 0));
        let (st, body) = call(&mut c, "POST", "/get", &AUTH, b"lock").await;
        assert_eq!((st, &body[..]), (200, &b"me"[..]));
        assert_eq!(call(&mut c, "POST", "/add", &AUTH, &[0; 3]).await.0, 400);
    }

    #[tokio::test]
    async fn errors_map_to_http_statuses() {
        let s = server();
        let mut c = connect(&s).await;
        let (st, body) = call(&mut c, "POST", "/nope", &[], b"").await;
        assert_eq!(st, 404);
        assert_eq!(body, b"unknown path /nope");
        let mut c = connect(&s).await;
        assert_eq!(call(&mut c, "GET", "/get", &[], b"").await.0, 405);
        let mut c = connect(&s).await;
        let (st, body) = call(&mut c, "POST", "/set", &AUTH, &[9, 0, 0, 0, 1]).await;
        assert_eq!(st, 400);
        assert!(
            std::str::from_utf8(&body)
                .unwrap()
                .contains("unexpected end")
        );
        // Announced length over the limit: refused without reading the body.
        let req = format!(
            "POST /get HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer s3cret\r\nContent-Length: {}\r\n\r\n",
            MAX_FRAME + 1
        );
        c.write_all(req.as_bytes()).await.unwrap();
        let mut buf = vec![0u8; 4096];
        let n = c.read(&mut buf).await.unwrap();
        let head = String::from_utf8_lossy(&buf[..n]);
        assert!(head.starts_with("HTTP/1.1 413"), "{head}");
        // A SET whose entry does not fit the cache: too large from dispatch.
        let mut c = connect(&s).await;
        let big = vec![0u8; 2 << 20];
        let set = wire::encode_set(b"big", &big);
        assert_eq!(call(&mut c, "POST", "/set", &AUTH, &set).await.0, 413);
    }

    /// A large body (received straight into the connection's buffer) is
    /// served, and so are the small requests after it.
    #[tokio::test]
    async fn a_large_body_and_the_requests_after_it_are_served() {
        let cache = Arc::new(Cache::for_tests(64 << 20, 1));
        let s = serve(&cache, opts());
        let mut c = connect(&s).await;
        let big: Vec<u8> = (0..2u32 << 20).map(|i| (i % 251) as u8).collect();
        let set = wire::encode_set(b"big", &big);
        assert_eq!(call(&mut c, "POST", "/set", &AUTH, &set).await.0, 200);
        for i in 0..20u8 {
            let set = wire::encode_set(&[i], &[i; 3]);
            assert_eq!(call(&mut c, "POST", "/set", &AUTH, &set).await.0, 200);
            assert_eq!(
                call(&mut c, "POST", "/get", &AUTH, &[i]).await,
                (200, vec![i; 3])
            );
        }
        let (st, body) = call(&mut c, "POST", "/get", &AUTH, b"big").await;
        assert!(st == 200 && body == big);
    }

    /// The request to `path` of a body of `len` bytes, up to that.
    fn head(path: &str, more: &str, len: usize) -> Vec<u8> {
        format!(
            "POST {path} HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer s3cret\r\n\
             {more}Content-Length: {len}\r\n\r\n"
        )
        .into_bytes()
    }

    /// Values that went straight into their entries, of `workers`' connections.
    fn filled(workers: &crate::worker::Workers) -> usize {
        let filled = &workers.probe().values_filled;
        filled.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// A large value is received straight into the entry that stores it, however it
    /// is set and in whatever pieces it arrives, and the requests behind it are
    /// answered in order. One that is too large or malformed is refused as a small
    /// one is.
    #[tokio::test]
    async fn large_values_are_received_straight_where_they_go() {
        let cache = Arc::new(Cache::for_tests(8 << 20, 1));
        let opts = opts();
        let workers = opts.workers.clone();
        let s = serve(&cache, opts);
        let c = connect(&s).await;
        let big: Vec<u8> = (0..3u32 << 20).map(|i| (i % 253) as u8).collect();
        let ok = b"HTTP/1.1 200 OK\r\ncontent-length: 0";
        let huge = vec![1u8; 9 << 20];
        let too_large = Cache::for_tests(8 << 20, 1).vacant(b"huge", huge.len(), 0);
        let too_large = too_large.unwrap_err().to_string();
        let mut malformed = wire::encode_set(b"k", &big[..1 << 20]).to_vec();
        malformed[..4].copy_from_slice(&u32::MAX.to_le_bytes());

        let mut req = Vec::new();
        let mut want: Vec<(u16, Vec<u8>)> = Vec::new();
        let mut post = |path: &str, body: &[u8], status, answer: &[u8]| {
            req.extend(head(path, "", body.len()));
            req.extend_from_slice(body);
            want.push((status, answer.to_vec()));
        };
        post("/set", &wire::encode_set(b"a", &big), 200, b"");
        post("/get", b"a", 200, &big);
        post(
            "/setex",
            &wire::encode_set_ex(b"x", &big[1..], 60_000),
            200,
            b"",
        );
        let y = wire::encode_set_xf(b"y", &big[2..1 << 20], 60_000, 1_000);
        post("/setxf", &y, 200, b"");
        post("/set", &wire::encode_set(b"huge", b"old"), 200, b"");
        post(
            "/set",
            &wire::encode_set(b"huge", &huge),
            413,
            too_large.as_bytes(),
        );
        post("/get", b"huge", 404, b"");
        post("/get", b"y", 200, &big[2..1 << 20]);
        let (mut r, mut w) = c.into_split();
        let writer = tokio::spawn(async move {
            for piece in req.chunks(100 << 10) {
                w.write_all(piece).await.unwrap();
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            w
        });
        let mut got = Vec::new();
        for (i, (status, body)) in want.iter().enumerate() {
            got.clear();
            while !got.ends_with(b"\r\n\r\n") {
                got.push(r.read_u8().await.unwrap());
            }
            let head = String::from_utf8_lossy(&got).into_owned();
            let line = format!("HTTP/1.1 {status} ");
            let length = format!("content-length: {}\r\n", body.len());
            assert!(
                head.starts_with(&line) && head.contains(&length),
                "{i}: {head}"
            );
            got.resize(body.len(), 0);
            r.read_exact(&mut got).await.unwrap();
            assert!(got == *body, "{i}: the body differs");
        }
        drop(writer.await.unwrap());
        assert_eq!(filled(&workers), 3, "values received where they go");
        let x = cache.get(b"x").unwrap();
        assert!(x.deadline() != 0 && x.early() == 0 && x.value() == big[1..]);
        let y = cache.get(b"y").unwrap();
        assert!(y.deadline() != 0 && y.early() != 0);

        // Its answer may come before all of it is sent, and closes nothing.
        let mut c = connect(&s).await;
        let (st, _) = call(&mut c, "POST", "/set", &AUTH, &malformed).await;
        assert_eq!(st, 400);
        assert_eq!(call(&mut c, "POST", "/ping", &AUTH, b"").await.0, 200);
        // As it does after one the client wants to be the last.
        let set = wire::encode_set(b"b", &big);
        c.write_all(&head("/set", "Connection: close\r\n", set.len()))
            .await
            .unwrap();
        c.write_all(&set).await.unwrap();
        let last = rest(&mut c, Duration::from_secs(5)).await;
        assert!(last.starts_with(ok), "{}", String::from_utf8_lossy(&last));
        assert!(String::from_utf8_lossy(&last).contains("\r\nconnection: close\r\n"));
        assert_eq!(filled(&workers), 4);
        assert!(cache.get(b"b").unwrap().value() == big[..]);
    }

    /// While a large value comes the connection is not idle: each part of it starts
    /// the wait again, and a shutdown waits for it, but not for one that has stopped
    /// coming, of which nothing is stored.
    #[tokio::test]
    async fn a_large_value_that_comes_slowly_is_waited_for() {
        let cache = Arc::new(Cache::for_tests(16 << 20, 1));
        let opts = opts().idle_timeout(Some(Duration::from_millis(400)));
        let workers = opts.workers.clone();
        let s = serve(&cache, opts);
        let big = vec![7u8; 2 << 20];

        let mut stalled = connect(&s).await;
        let set = wire::encode_set(b"stalled", &big);
        let start = std::time::Instant::now();
        stalled
            .write_all(&head("/set", "", set.len()))
            .await
            .unwrap();
        stalled.write_all(&set[..set.len() / 2]).await.unwrap();
        let answer = rest(&mut stalled, Duration::from_secs(5)).await;
        assert!(answer.is_empty() && cache.get(b"stalled").is_none());
        assert!(start.elapsed() >= Duration::from_millis(350), "not before");

        let mut slow = connect(&s).await;
        let set = wire::encode_set(b"slow", &big);
        slow.write_all(&head("/set", "", set.len())).await.unwrap();
        let parts: Vec<_> = set.chunks(set.len() / 6).collect();
        for part in &parts[..4] {
            slow.write_all(part).await.unwrap();
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        let run = std::thread::spawn(move || s.shutdown());
        for part in &parts[4..] {
            tokio::time::sleep(Duration::from_millis(200)).await;
            slow.write_all(part).await.unwrap();
        }
        let answer = rest(&mut slow, Duration::from_secs(5)).await;
        let answer = String::from_utf8(answer).unwrap();
        assert!(answer.starts_with("HTTP/1.1 200 "), "{answer}");
        assert!(answer.contains("\r\nconnection: close\r\n"), "{answer}");
        run.join().unwrap();
        assert_eq!(filled(&workers), 1);
        assert!(cache.get(b"slow").unwrap().value() == big[..]);
    }

    #[tokio::test]
    async fn chunked_body_over_the_limit_is_refused() {
        let s = server();
        let mut c = connect(&s).await;
        // Refused at the chunk size line, before any of its data.
        let req = format!(
            "POST /get HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer s3cret\r\n\
             Transfer-Encoding: chunked\r\n\r\n{:x}\r\n",
            MAX_FRAME + 1
        );
        c.write_all(req.as_bytes()).await.unwrap();
        let mut rest = Vec::new();
        c.read_to_end(&mut rest).await.unwrap();
        let head = String::from_utf8_lossy(&rest);
        assert!(head.starts_with("HTTP/1.1 413"), "{head}");
    }

    #[tokio::test]
    async fn bearer_token_is_required_except_for_health() {
        let s = server();
        let mut c = connect(&s).await;
        assert_eq!(call(&mut c, "GET", "/health", &[], b"").await.0, 200);
        let keys = b"k";
        // Every response before the token is verified closes the
        // connection, so each attempt gets a fresh one.
        let mut c = connect(&s).await;
        let (st, body) = call(&mut c, "POST", "/get", &[], keys).await;
        assert_eq!((st, &body[..]), (401, &b"auth required"[..]));
        for auth in ["Bearer s3cre", "Basic s3cret", "Bearer", "Bearers3cret"] {
            let mut c = connect(&s).await;
            let h = [("Authorization", auth)];
            assert_eq!(
                call(&mut c, "POST", "/get", &h, keys).await.0,
                401,
                "{auth}"
            );
        }
        let mut c = connect(&s).await;
        let right = [("Authorization", "Bearer s3cret")];
        assert_eq!(call(&mut c, "POST", "/get", &right, keys).await.0, 404);
        assert_eq!(call(&mut c, "POST", "/get", &right, keys).await.0, 404);
        // The scheme is case-insensitive.
        let lower = [("Authorization", "bearer s3cret")];
        assert_eq!(call(&mut c, "POST", "/get", &lower, keys).await.0, 404);
    }

    /// Without it Prometheus 3 does not read them.
    #[tokio::test]
    async fn metrics_say_their_format() {
        let s = server();
        let mut c = connect(&s).await;
        c.write_all(
            b"GET /metrics HTTP/1.1\r\nhost: h\r\nauthorization: Bearer s3cret\r\nconnection: close\r\n\r\n",
        )
        .await
        .unwrap();
        let mut raw = String::new();
        c.read_to_string(&mut raw).await.unwrap();
        let (head, body) = raw.split_once("\r\n\r\n").unwrap();
        let format = "\r\ncontent-type: text/plain; version=0.0.4";
        assert!(head.contains(format), "{head}");
        assert!(body.starts_with("# HELP "), "{body}");
    }

    #[tokio::test]
    async fn metrics_are_authenticated_and_count_operations() {
        let s = server();
        // Refused without the token (and counted); wrong method refused.
        let mut c = connect(&s).await;
        assert_eq!(call(&mut c, "GET", "/metrics", &[], b"").await.0, 401);
        let mut c = connect(&s).await;
        assert_eq!(call(&mut c, "POST", "/metrics", &AUTH, b"").await.0, 405);
        let mut c = connect(&s).await;
        let set = wire::encode_set(b"k", b"v");
        assert_eq!(call(&mut c, "POST", "/set", &AUTH, &set).await.0, 200);
        assert_eq!(call(&mut c, "POST", "/get", &AUTH, b"k").await.0, 200);
        assert_eq!(call(&mut c, "POST", "/get", &AUTH, b"x").await.0, 404);
        assert_eq!(call(&mut c, "POST", "/del", &AUTH, b"k").await.0, 200);
        assert_eq!(call(&mut c, "POST", "/del", &AUTH, b"k").await.0, 404);
        assert_eq!(call(&mut c, "POST", "/set", &AUTH, &set).await.0, 200);
        let (st, body) = call(&mut c, "POST", "/getdel", &AUTH, b"k").await;
        assert_eq!((st, &body[..]), (200, &b"v"[..]));
        assert_eq!(call(&mut c, "POST", "/getdel", &AUTH, b"k").await.0, 404);
        let big = wire::encode_set(b"big", &vec![0u8; 2 << 20]);
        assert_eq!(call(&mut c, "POST", "/set", &AUTH, &big).await.0, 413);
        let (st, body) = call(&mut c, "GET", "/metrics", &AUTH, b"").await;
        assert_eq!(st, 200);
        let text = String::from_utf8(body).unwrap();
        let build = format!(
            "oxicache_build_info{{version=\"{}\"}} 1",
            env!("CARGO_PKG_VERSION")
        );
        for line in [
            "oxicache_get_hits_total 1",
            "oxicache_get_misses_total 1",
            // GETDEL counts as a DEL.
            "oxicache_del_hits_total 2",
            "oxicache_del_misses_total 2",
            "oxicache_set_too_large_total 1",
            "oxicache_auth_failures_total 1",
            "oxicache_evictions_total 0",
            "oxicache_items 0",
            "oxicache_used_bytes 0",
            "oxicache_capacity_bytes 1048576",
            "oxicache_max_connections 10000",
            "oxicache_accept_waits_total 0",
            "oxicache_open_connections",
            "oxicache_uptime_seconds",
            build.as_str(),
        ] {
            assert!(text.contains(line), "missing {line} in:\n{text}");
        }
    }

    /// Requests over both front ends of one server, in every shape they are
    /// served in, end up in one report; the token never does.
    #[tokio::test]
    async fn hotkeys_reports_what_both_listeners_served() {
        let cache = Arc::new(Cache::for_tests(16 << 20, 1));
        let opts = opts();
        let s = serve(&cache, opts.clone());
        let tcp = serve_tcp(&cache, opts);
        let mut c = connect(&s).await;
        assert_eq!(call(&mut c, "GET", "/hotkeys", &[], b"").await.0, 401);
        let mut c = connect(&s).await;
        assert_eq!(call(&mut c, "POST", "/hotkeys", &AUTH, b"").await.0, 405);

        let mut c = connect(&s).await;
        // `call` writes the head and the body apart.
        c.set_nodelay(true).unwrap();
        for _ in 0..3000 {
            assert_eq!(call(&mut c, "POST", "/get", &AUTH, b"web").await.0, 404);
        }
        let frame = |op: Op, body: &[u8]| {
            let mut f = wire::encode_header(op as u8, body.len()).to_vec();
            f.extend_from_slice(body);
            f
        };
        let mut t = connect(&tcp).await;
        let mut head = [0; wire::HEADER_LEN];
        t.write_all(&frame(Op::Auth, b"s3cret")).await.unwrap();
        t.read_exact(&mut head).await.unwrap();
        let mut identity = vec![0; wire::decode_header(&head).1];
        t.read_exact(&mut identity).await.unwrap();
        // Sent again: answered, and still not a key.
        let two = [frame(Op::Auth, b"s3cret"), frame(Op::Del, b"\x01tcp")].concat();
        for _ in 0..3000 {
            t.write_all(&two).await.unwrap();
            t.read_exact(&mut head).await.unwrap();
            t.read_exact(&mut identity).await.unwrap();
            t.read_exact(&mut head).await.unwrap();
        }

        // Nor does what a peer without the token asks for.
        for _ in 0..1500 {
            let mut t = connect(&tcp).await;
            t.write_all(&frame(Op::Get, b"evil")).await.unwrap();
            t.read_exact(&mut head).await.unwrap();
            assert_eq!(wire::decode_header(&head).0, Status::Unauthorized as u8);
        }

        let (st, body) = call(&mut c, "GET", "/hotkeys", &AUTH, b"").await;
        assert_eq!(st, 200);
        let text = String::from_utf8(body).unwrap();
        assert!(text.starts_with("# "), "{text}");
        assert!(text.contains("\t3\tweb\n"), "{text}");
        assert!(text.contains("\t4\t\\x01tcp\n"), "{text}");
        assert!(!text.contains("s3cret"), "{text}");
        assert!(!text.contains("evil"), "{text}");
    }

    #[tokio::test]
    async fn shutdown_closes_idle_keepalive_connections() {
        let s = server();
        let mut c = connect(&s).await;
        assert_eq!(call(&mut c, "POST", "/ping", &AUTH, b"").await.0, 200);
        let run = std::thread::spawn(move || s.shutdown());
        // Closed by the stop, well before the drain timeout would abort it.
        let rest = rest(&mut c, Duration::from_secs(1)).await;
        assert!(rest.is_empty());
        drop(c);
        run.join().unwrap();
    }

    /// A request in progress when the stop comes is answered, with
    /// `connection: close`, and the connection closed.
    #[tokio::test]
    async fn shutdown_answers_the_request_in_progress() {
        let s = server();
        let mut c = connect(&s).await;
        c.write_all(b"POST /ping HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer s3cret\r\nContent-Length: 2\r\n\r\nh")
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        let run = std::thread::spawn(move || s.shutdown());
        tokio::time::sleep(Duration::from_millis(50)).await;
        c.write_all(b"i").await.unwrap();
        let rest = rest(&mut c, Duration::from_secs(1)).await;
        let raw = String::from_utf8(rest).unwrap();
        assert!(
            raw.starts_with("HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n"),
            "{raw}"
        );
        run.join().unwrap();
    }

    /// A lingering close ends as soon as the peer closes its side: the
    /// connection's slot is free again at once, not after a read timeout.
    #[tokio::test]
    async fn a_closed_peer_frees_its_slot_at_once() {
        let s = server();
        for _ in 0..3 {
            let mut c = connect(&s).await;
            c.write_all(b"GET /health HTTP/1.1\r\nHost: x\r\n\r\n")
                .await
                .unwrap();
            let rest = rest(&mut c, Duration::from_secs(1)).await;
            assert!(String::from_utf8_lossy(&rest).starts_with("HTTP/1.1 200 "));
            drop(c);
            let start = std::time::Instant::now();
            while s.open_connections() != 0 {
                assert!(
                    start.elapsed() < Duration::from_millis(300),
                    "the slot is still held"
                );
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        }
    }

    /// No keep-alive without the token: `/health`, an unknown path, a
    /// wrong method and a refused request all end the connection at once,
    /// even with a body that was already read and no idle timeout.
    #[tokio::test]
    async fn responses_before_auth_close_the_connection() {
        let s = server_with(opts().idle_timeout(None));
        let keys = Bytes::from_static(b"k");
        for (method, path, headers, body, code) in [
            ("GET", "/health", &[][..], &b""[..], 200),
            ("POST", "/nope", &[], &b""[..], 404),
            ("GET", "/get", &[], &b""[..], 405),
            ("POST", "/get", &[], &b""[..], 401),
            (
                "POST",
                "/ping",
                &[("Authorization", "Bearer wrong")],
                &keys[..],
                401,
            ),
        ] {
            let mut c = connect(&s).await;
            assert_eq!(call(&mut c, method, path, headers, body).await.0, code);
            let rest = rest(&mut c, Duration::from_secs(5)).await;
            assert!(rest.is_empty(), "{method} {path}");
        }
        // With the token the connection stays open across requests.
        let mut c = connect(&s).await;
        for _ in 0..2 {
            assert_eq!(
                call(&mut c, "POST", "/ping", &AUTH, b"").await,
                (200, vec![])
            );
        }
    }

    #[tokio::test]
    async fn idle_keepalive_connection_is_closed_after_the_timeout() {
        let s = server_with(opts().idle_timeout(Some(Duration::from_millis(200))));
        let mut c = connect(&s).await;
        assert_eq!(call(&mut c, "POST", "/ping", &AUTH, b"").await.0, 200);
        let start = std::time::Instant::now();
        let rest = rest(&mut c, Duration::from_secs(5)).await;
        assert!(rest.is_empty());
        assert!(start.elapsed() >= Duration::from_millis(150), "not before");
    }

    #[tokio::test]
    async fn connection_limit_is_shared_with_the_tcp_front_end() {
        let opts = opts().max_connections(NonZeroUsize::MIN);
        let cache = Arc::new(Cache::for_tests(1 << 20, 1));
        let t = serve_tcp(&cache, opts.clone());
        let h = serve(&cache, opts);
        // One TCP connection uses up the whole budget...
        let mut over_tcp = connect(&t).await;
        over_tcp
            .write_all(&wire::encode_header(Op::Auth as u8, 6))
            .await
            .unwrap();
        over_tcp.write_all(b"s3cret").await.unwrap();
        let mut hdr = [0u8; wire::HEADER_LEN];
        over_tcp.read_exact(&mut hdr).await.unwrap();
        assert_eq!(h.open_connections(), 1);
        // ...so HTTP is not answered until it closes.
        let mut c = connect(&h).await;
        c.write_all(b"GET /health HTTP/1.1\r\nHost: x\r\n\r\n")
            .await
            .unwrap();
        let mut buf = [0u8; 64];
        assert!(
            tokio::time::timeout(Duration::from_millis(300), c.read(&mut buf))
                .await
                .is_err()
        );
        drop(over_tcp);
        let n = tokio::time::timeout(Duration::from_secs(5), c.read(&mut buf))
            .await
            .expect("served once the slot frees up")
            .unwrap();
        assert!(String::from_utf8_lossy(&buf[..n]).starts_with("HTTP/1.1 200"));
    }

    /// A slot freed at the limit goes to the front end that has waited
    /// longest, not to the one whose listener asks next.
    #[tokio::test]
    async fn freed_slots_go_to_the_front_ends_in_the_order_they_waited() {
        let opts = opts().max_connections(NonZeroUsize::MIN);
        let cache = Arc::new(Cache::for_tests(1 << 20, 1));
        let t = serve_tcp(&cache, opts.clone());
        let h = serve(&cache, opts);
        let auth = |c: TcpStream| async move {
            let mut c = c;
            c.write_all(&wire::encode_header(Op::Auth as u8, 6))
                .await
                .unwrap();
            c.write_all(b"s3cret").await.unwrap();
            c
        };
        let mut hdr = [0u8; wire::HEADER_LEN];
        let mut first = auth(connect(&t).await).await;
        first.read_exact(&mut hdr).await.unwrap();
        // HTTP waits first, then a second TCP connection. The blank line
        // ahead of its request (which a server ignores, RFC 9112 2.2) gets
        // it handed over by the listener (`TCP_DEFER_ACCEPT`).
        let mut over_http = connect(&h).await;
        over_http.write_all(b"\r\n").await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut second = auth(connect(&t).await).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        drop(first);
        let (st, _) = tokio::time::timeout(
            Duration::from_secs(5),
            call(&mut over_http, "POST", "/ping", &AUTH, b""),
        )
        .await
        .expect("HTTP served first");
        assert_eq!(st, 200);
        assert!(
            tokio::time::timeout(Duration::from_millis(300), second.read_exact(&mut hdr))
                .await
                .is_err(),
            "served while HTTP holds the slot"
        );
        drop(over_http);
        tokio::time::timeout(Duration::from_secs(5), second.read_exact(&mut hdr))
            .await
            .expect("served once the slot frees up")
            .unwrap();
        assert_eq!(wire::decode_header(&hdr).0, Status::Ok as u8);
    }

    #[tokio::test]
    async fn tls_serves_the_same_api() {
        let s = server_with(opts().tls(Some(crate::tls::testing::server())));
        assert!(s.is_tls());
        let addr = s.local_addr();
        let (connector, name) = crate::tls::testing::client();
        let tcp = TcpStream::connect(addr).await.unwrap();
        let mut c = connector.connect(name, tcp).await.unwrap();
        let set = wire::encode_set(b"k", b"v");
        assert_eq!(call(&mut c, "POST", "/set", &AUTH, &set).await.0, 200);
        let (st, body) = call(&mut c, "POST", "/get", &AUTH, b"k").await;
        assert_eq!((st, &body[..]), (200, &b"v"[..]));
        // Plain HTTP to a TLS listener gets no HTTP answer at all.
        let mut plain = TcpStream::connect(addr).await.unwrap();
        plain
            .write_all(b"GET /health HTTP/1.1\r\nHost: x\r\n\r\n")
            .await
            .unwrap();
        let rest = rest(&mut plain, Duration::from_secs(5)).await;
        assert!(
            !rest.starts_with(b"HTTP/"),
            "{}",
            String::from_utf8_lossy(&rest)
        );
    }

    #[tokio::test]
    async fn broken_request_is_reported_not_fatal() {
        let s = server();
        let mut c = connect(&s).await;
        c.write_all(b"NOT HTTP\r\n\r\n").await.unwrap();
        let mut rest = Vec::new();
        c.read_to_end(&mut rest).await.unwrap();
        assert!(String::from_utf8_lossy(&rest).starts_with("HTTP/1.1 400"));
        let mut c = connect(&s).await;
        assert_eq!(call(&mut c, "GET", "/health", &[], b"").await.0, 200);
    }
}
