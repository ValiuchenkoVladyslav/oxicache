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
use oxicache_core::Value;
use oxicache_core::epoch::Guard;
use oxicache_wire::io::{FrameWriter, INLINE_BODY};
use oxicache_wire::{HEADER_LEN, Op, Status};

use crate::h1::{self, Answer, H1, Head, Method, Response, Verdict};
use crate::hot;
use crate::tcp::{self, MAX_FRAME, MAX_RESPONSE, Shared, Slot};
use crate::worker::{Session, Warm};

/// Whether a request can bring `token`: a header's value has no control characters
/// but tabs, and what is blank around it is no part of it.
pub fn can_carry(token: &[u8]) -> bool {
    token.trim_ascii() == token && !token.iter().any(|&b| b.is_ascii_control() && b != b'\t')
}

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
            effects,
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
            let failures = &effects.metrics.auth_failures;
            failures.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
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
                    Response::new(200, effects.metrics.hot.render(), false)
                } else {
                    // Prometheus takes no answer that does not say its format,
                    // from version 3 on.
                    Response::new(
                        200,
                        effects.metrics.render(cache, limit, effects.log.as_deref()),
                        false,
                    )
                    .with_headers("\r\ncontent-type: text/plain; version=0.0.4")
                })
            }
        }
    }

    #[inline]
    fn handle(&self, op: u8, body: &[u8], answer: Answer<'_>, guard: &Guard) {
        if hot::due() {
            self.0.effects.metrics.hot.sample_request(op, body);
        }
        if op == Op::Get as u8 {
            self.get(body, answer, guard)
        } else {
            self.other(op, body, answer, guard)
        }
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

    /// Serve any other op: its frame made first, since the length of its
    /// body goes before it.
    #[inline(never)]
    fn other(&self, op: u8, body: &[u8], answer: Answer<'_>, guard: &Guard) {
        ANSWER.with_borrow_mut(|frame| {
            tcp::dispatch(op, body, &self.0.cache, &self.0.effects, frame, guard);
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
    use crate::log::Log;
    use crate::tcp::tests::{SOON, frame, open, reply, send, until_closed};
    use crate::tcp::{Options, Running, Server};
    use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
    use tokio::net::TcpStream;
    use tokio::time::{sleep, timeout};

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
    async fn call(
        c: &mut (impl AsyncRead + AsyncWrite + Unpin),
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
            let n = c.read_buf(&mut buf).await.unwrap();
            assert!(n > 0, "connection closed before a response");
            if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break i + 4;
            }
        };
        let mut body = buf.split_off(head_end);
        let head = String::from_utf8(buf).unwrap();
        let status = head.split_whitespace().nth(1).unwrap().parse().unwrap();
        let mut lines = head.lines();
        let len = lines.find_map(|l| l.strip_prefix("content-length: "));
        let (len, got) = (len.unwrap().parse().unwrap(), body.len());
        assert!(got <= len, "{got} bytes of a body of {len}");
        body.resize(len, 0);
        c.read_exact(&mut body[got..]).await.unwrap();
        (status, body)
    }

    /// [`call`] with the token, as every operation is asked for.
    async fn post(
        c: &mut (impl AsyncRead + AsyncWrite + Unpin),
        path: &str,
        body: &[u8],
    ) -> (u16, Vec<u8>) {
        call(c, "POST", path, &AUTH, body).await
    }

    const HEALTH: &str = "GET /health HTTP/1.1\r\nHost: x\r\n\r\n";

    /// Send `req` and return all that comes until the server closes.
    async fn last(c: &mut TcpStream, req: &str) -> String {
        c.write_all(req.as_bytes()).await.unwrap();
        String::from_utf8(until_closed(c, SOON).await).unwrap()
    }

    #[tokio::test]
    async fn roundtrip_on_one_keepalive_connection() {
        let s = server();
        let mut c = open(&s).await;
        let (st, body) = call(&mut c, "GET", "/health", &[], b"").await;
        assert_eq!((st, body.len()), (200, 0));
        // `/health` closed that one; the token keeps the next one open.
        let mut c = open(&s).await;
        let set = wire::encode_set(b"k", b"v");
        assert_eq!(post(&mut c, "/set", &set).await, (200, vec![]));
        assert_eq!(post(&mut c, "/get", b"k").await, (200, "v".into()));
        // A missing key is 404 with no body, on the same connection.
        assert_eq!(post(&mut c, "/get", b"x").await, (404, vec![]));
        let mut b = wire::BatchEncoder::new();
        b.get(b"k");
        b.del(b"k");
        b.del(b"k");
        let (st, body) = post(&mut c, "/batch", &b.finish()).await;
        assert_eq!(st, 200);
        let (ok, miss) = (Status::Ok as u8, Status::NotFound as u8);
        assert_eq!(
            wire::decode_replies(body.into()).unwrap()[..],
            [(ok, "v".into()), (ok, "".into()), (miss, "".into())]
        );
        assert_eq!(post(&mut c, "/del", b"k").await, (404, vec![]));
    }

    /// On every answer, whether the API or the HTTP server under it made it.
    #[tokio::test]
    async fn every_response_names_the_server() {
        let log = Arc::new(Log::for_tests(false));
        let opts = opts().identity("cache-0", "eu-1a").log(Some(log));
        let instance = opts.identity.instance;
        let want = format!(
            "\r\noxicache-server: name=cache-0; zone=eu-1a; instance={instance:016x}; log=1\r\n"
        );
        let s = server_with(opts);
        let host = "host: h\r\n";
        let auth = format!("{host}authorization: Bearer s3cret\r\nconnection: close\r\n");
        for (status, line, headers, body) in [
            (200, "POST /ping", &auth[..], ""),
            (
                404,
                "POST /get",
                &format!("{auth}content-length: 1\r\n"),
                "k",
            ),
            (200, "GET /health", host, ""),
            (200, "HEAD /health", host, ""),
            (405, "POST /health", host, ""),
            (401, "POST /ping", host, ""),
            (404, "GET /nope", host, ""),
            (405, "GET /get", host, ""),
            (400, "GET /health", "", ""),
            (
                501,
                "POST /ping",
                &format!("{host}transfer-encoding: gzip\r\n"),
                "",
            ),
        ] {
            let req = format!("{line} HTTP/1.1\r\n{headers}\r\n{body}");
            let raw = last(&mut open(&s).await, &req).await;
            let line = format!("HTTP/1.1 {status} ");
            assert!(raw.starts_with(&line), "{req}: {raw}");
            assert_eq!(raw.matches(&want).count(), 1, "{req}: {raw}");
        }
    }

    #[tokio::test]
    async fn set_ex_path_takes_a_ttl() {
        let cache = Arc::new(Cache::for_tests(1 << 20, 1));
        let s = serve(&cache, opts());
        let mut c = open(&s).await;
        let set = wire::encode_set_ex(b"t", b"v", 60_000);
        assert_eq!(post(&mut c, "/setex", &set).await, (200, vec![]));
        assert_eq!(post(&mut c, "/get", b"t").await, (200, "v".into()));
        assert!(cache.get(b"t").unwrap().deadline() > 0);
        cache.advance(61_000);
        assert_eq!(post(&mut c, "/get", b"t").await, (404, vec![]));
    }

    #[tokio::test]
    async fn set_xf_path_takes_a_ttl_and_a_window() {
        let cache = Arc::new(Cache::for_tests(1 << 20, 1));
        let s = serve(&cache, opts());
        let mut c = open(&s).await;
        let set = wire::encode_set_xf(b"t", b"v", 60_000, 1_000);
        assert_eq!(post(&mut c, "/setxf", &set).await, (200, vec![]));
        assert_eq!(post(&mut c, "/get", b"t").await, (200, "v".into()));
        let e = cache.get(b"t").unwrap();
        assert!(e.deadline() > 0 && e.early() > 0);
    }

    #[tokio::test]
    async fn lease_paths_answer_202_and_409() {
        let s = server();
        let mut c = open(&s).await;
        let get = wire::encode_lease_get(b"k", 10_000);
        let (st, token) = post(&mut c, "/leaseget", &get).await;
        assert_eq!(st, 202);
        let token = wire::lease_token(&token).unwrap();
        let (st, wait) = post(&mut c, "/leaseget", &get).await;
        assert_eq!(st, 409);
        assert!(wire::retry_ms(&wait).unwrap() >= 1);
        let set = wire::encode_lease_set(b"k", b"v", token, 0, 0);
        assert_eq!(post(&mut c, "/leaseset", &set).await.0, 200);
        assert_eq!(post(&mut c, "/leaseset", &set).await, (404, vec![]));
        assert_eq!(post(&mut c, "/leaseget", &get).await, (200, "v".into()));
    }

    #[tokio::test]
    async fn ttl_paths() {
        let s = server();
        let mut c = open(&s).await;
        let expire = wire::encode_expire(b"k", 30_000);
        assert_eq!(post(&mut c, "/expire", &expire).await.0, 404);
        assert_eq!(post(&mut c, "/ttl", b"k").await.0, 404);
        let set = wire::encode_set(b"k", b"v");
        assert_eq!(post(&mut c, "/set", &set).await.0, 200);
        assert_eq!(post(&mut c, "/expire", &expire).await, (200, vec![]));
        let (st, body) = post(&mut c, "/ttl", b"k").await;
        assert_eq!(st, 200);
        let left = wire::ttl_ms(&body).unwrap();
        assert!((29_000..=30_000).contains(&left), "{left}");
        assert_eq!(post(&mut c, "/persist", b"k").await, (200, vec![]));
        let (st, body) = post(&mut c, "/ttl", b"k").await;
        assert_eq!((st, wire::ttl_ms(&body)), (200, Ok(0)));
    }

    #[tokio::test]
    async fn take_path() {
        let s = server();
        let mut c = open(&s).await;
        let body = wire::encode_take([wire::Bucket {
            key: b"b",
            capacity: 1,
            refill_us: 60_000_000,
        }]);
        // Refused or not, it is an answer.
        for allowed in [true, false] {
            let (st, body) = post(&mut c, "/take", &body).await;
            assert_eq!(st, 200);
            let r = wire::take_reply(&body, 1).unwrap();
            assert_eq!((r.retry_us == 0, r.remaining), (allowed, vec![0]));
        }
    }

    #[tokio::test]
    async fn incr_and_decr_paths() {
        let s = server();
        let mut c = open(&s).await;
        for (path, n) in [("/incr", 3), ("/incr", 6), ("/decr", 3), ("/decr", 0)] {
            let body = wire::encode_incr(b"n", 3, 0);
            let (st, body) = post(&mut c, path, &body).await;
            assert_eq!((st, wire::incr_value(&body)), (200, Ok(n)));
        }
    }

    #[tokio::test]
    async fn add_path_answers_412_when_the_key_is_cached() {
        let s = server();
        let mut c = open(&s).await;
        let add = wire::encode_set_xf(b"lock", b"me", 30_000, 0);
        assert_eq!(post(&mut c, "/add", &add).await, (200, vec![]));
        let other = wire::encode_set_xf(b"lock", b"you", 30_000, 0);
        assert_eq!(post(&mut c, "/add", &other).await, (412, vec![]));
        assert_eq!(post(&mut c, "/get", b"lock").await, (200, "me".into()));
    }

    #[tokio::test]
    async fn errors_map_to_http_statuses() {
        let s = server();
        let mut c = open(&s).await;
        let unknown = call(&mut c, "POST", "/nope", &[], b"").await;
        assert_eq!(unknown, (404, "unknown path /nope".into()));
        let mut c = open(&s).await;
        assert_eq!(call(&mut c, "GET", "/get", &[], b"").await.0, 405);
        let mut c = open(&s).await;
        let (st, body) = post(&mut c, "/set", &[9, 0, 0, 0, 1]).await;
        assert_eq!(st, 400);
        let why = str::from_utf8(&body).unwrap();
        assert!(why.contains("unexpected end"), "{why}");
        for path in ["/setex", "/setxf", "/expire", "/take", "/incr", "/add"] {
            assert_eq!(post(&mut c, path, &[0; 3]).await.0, 400, "{path}");
        }
        // Announced length over the limit: refused without reading the body.
        let req = format!(
            "POST /get HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer s3cret\r\nContent-Length: {}\r\n\r\n",
            MAX_FRAME + 1
        );
        let refused = last(&mut c, &req).await;
        assert!(refused.starts_with("HTTP/1.1 413"), "{refused}");
        // A SET whose entry does not fit the cache: too large from dispatch.
        let mut c = open(&s).await;
        let set = wire::encode_set(b"big", &vec![0; 2 << 20]);
        assert_eq!(post(&mut c, "/set", &set).await.0, 413);
    }

    /// A large body (received straight into the connection's buffer) is
    /// served, and so are the small requests after it.
    #[tokio::test]
    async fn a_large_body_and_the_requests_after_it_are_served() {
        let cache = Arc::new(Cache::for_tests(64 << 20, 1));
        let s = serve(&cache, opts());
        let mut c = open(&s).await;
        let big: Vec<u8> = (0..2u32 << 20).map(|i| (i % 251) as u8).collect();
        let set = wire::encode_set(b"big", &big);
        assert_eq!(post(&mut c, "/set", &set).await.0, 200);
        for i in 0..20u8 {
            let set = wire::encode_set(&[i], &[i; 3]);
            assert_eq!(post(&mut c, "/set", &set).await.0, 200);
            assert_eq!(post(&mut c, "/get", &[i]).await, (200, vec![i; 3]));
        }
        assert!(post(&mut c, "/get", b"big").await == (200, big));
    }

    #[tokio::test]
    async fn chunked_body_over_the_limit_is_refused() {
        let s = server();
        let mut c = open(&s).await;
        // Refused at the chunk size line, before any of its data.
        let req = format!(
            "POST /get HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer s3cret\r\n\
             Transfer-Encoding: chunked\r\n\r\n{:x}\r\n",
            MAX_FRAME + 1
        );
        let refused = last(&mut c, &req).await;
        assert!(refused.starts_with("HTTP/1.1 413"), "{refused}");
    }

    #[tokio::test]
    async fn bearer_token_is_required_except_for_health() {
        let s = server();
        let mut c = open(&s).await;
        assert_eq!(call(&mut c, "GET", "/health", &[], b"").await.0, 200);
        let keys = b"k";
        // Every response before the token is verified closes the
        // connection, so each attempt gets a fresh one.
        let mut c = open(&s).await;
        let (st, body) = call(&mut c, "POST", "/get", &[], keys).await;
        assert_eq!((st, &body[..]), (401, &b"auth required"[..]));
        for auth in ["Bearer s3cre", "Basic s3cret", "Bearer", "Bearers3cret"] {
            let mut c = open(&s).await;
            let h = [("Authorization", auth)];
            assert_eq!(
                call(&mut c, "POST", "/get", &h, keys).await.0,
                401,
                "{auth}"
            );
        }
        let mut c = open(&s).await;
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
        let req = "GET /metrics HTTP/1.1\r\nhost: h\r\nauthorization: Bearer s3cret\r\nconnection: close\r\n\r\n";
        let raw = last(&mut open(&s).await, req).await;
        let (head, body) = raw.split_once("\r\n\r\n").unwrap();
        let format = "\r\ncontent-type: text/plain; version=0.0.4";
        assert!(head.contains(format), "{head}");
        assert!(body.starts_with("# HELP "), "{body}");
    }

    #[tokio::test]
    async fn metrics_are_authenticated_and_count_operations() {
        let s = server();
        // Refused without the token (and counted); wrong method refused.
        let mut c = open(&s).await;
        assert_eq!(call(&mut c, "GET", "/metrics", &[], b"").await.0, 401);
        let mut c = open(&s).await;
        assert_eq!(post(&mut c, "/metrics", b"").await.0, 405);
        let mut c = open(&s).await;
        let set = wire::encode_set(b"k", b"v");
        assert_eq!(post(&mut c, "/set", &set).await.0, 200);
        assert_eq!(post(&mut c, "/get", b"k").await.0, 200);
        assert_eq!(post(&mut c, "/get", b"x").await.0, 404);
        assert_eq!(post(&mut c, "/del", b"k").await.0, 200);
        assert_eq!(post(&mut c, "/del", b"k").await.0, 404);
        assert_eq!(post(&mut c, "/set", &set).await.0, 200);
        assert_eq!(post(&mut c, "/getdel", b"k").await, (200, "v".into()));
        assert_eq!(post(&mut c, "/getdel", b"k").await.0, 404);
        let big = wire::encode_set(b"big", &vec![0u8; 2 << 20]);
        assert_eq!(post(&mut c, "/set", &big).await.0, 413);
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
        let mut c = open(&s).await;
        assert_eq!(call(&mut c, "GET", "/hotkeys", &[], b"").await.0, 401);
        let mut c = open(&s).await;
        assert_eq!(post(&mut c, "/hotkeys", b"").await.0, 405);

        let mut c = open(&s).await;
        // `call` writes the head and the body apart.
        c.set_nodelay(true).unwrap();
        for _ in 0..3000 {
            assert_eq!(post(&mut c, "/get", b"web").await.0, 404);
        }
        let mut t = open(&tcp).await;
        send(&mut t, Op::Auth, b"s3cret").await;
        assert_eq!(reply(&mut t).await.0, Status::Ok);
        // Sent again: answered, and still not a key.
        let mut two = Vec::new();
        frame(&mut two, Op::Auth as u8, b"s3cret");
        frame(&mut two, Op::Del as u8, b"\x01tcp");
        for _ in 0..3000 {
            t.write_all(&two).await.unwrap();
            assert_eq!(reply(&mut t).await.0, Status::Ok);
            assert_eq!(reply(&mut t).await.0, Status::NotFound);
        }

        // Nor does what a peer without the token asks for.
        for _ in 0..1500 {
            let mut t = open(&tcp).await;
            send(&mut t, Op::Get, b"evil").await;
            assert_eq!(reply(&mut t).await.0, Status::Unauthorized);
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
        let mut c = open(&s).await;
        assert_eq!(post(&mut c, "/ping", b"").await.0, 200);
        let run = std::thread::spawn(move || s.shutdown());
        // Closed by the stop, well before the drain timeout would abort it.
        let rest = until_closed(&mut c, Duration::from_secs(1)).await;
        assert!(rest.is_empty());
        drop(c);
        run.join().unwrap();
    }

    /// A request in progress when the stop comes is answered, with
    /// `connection: close`, and the connection closed.
    #[tokio::test]
    async fn shutdown_answers_the_request_in_progress() {
        let s = server();
        let mut c = open(&s).await;
        c.write_all(b"POST /ping HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer s3cret\r\nContent-Length: 2\r\n\r\nh")
            .await
            .unwrap();
        sleep(Duration::from_millis(50)).await;
        let run = std::thread::spawn(move || s.shutdown());
        sleep(Duration::from_millis(50)).await;
        c.write_all(b"i").await.unwrap();
        let raw = until_closed(&mut c, Duration::from_secs(1)).await;
        let raw = String::from_utf8(raw).unwrap();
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
            let mut c = open(&s).await;
            c.write_all(HEALTH.as_bytes()).await.unwrap();
            let answer = until_closed(&mut c, Duration::from_secs(1)).await;
            assert!(answer.starts_with(b"HTTP/1.1 200 "));
            drop(c);
            let start = std::time::Instant::now();
            while s.open_connections() != 0 {
                assert!(
                    start.elapsed() < Duration::from_millis(300),
                    "the slot is still held"
                );
                sleep(Duration::from_millis(2)).await;
            }
        }
    }

    /// No keep-alive without the token: `/health`, an unknown path, a
    /// wrong method and a refused request all end the connection at once,
    /// even with a body that was already read and no idle timeout.
    #[tokio::test]
    async fn responses_before_auth_close_the_connection() {
        let s = server_with(opts().idle_timeout(None));
        let wrong = [("Authorization", "Bearer wrong")];
        for (method, path, headers, body, code) in [
            ("GET", "/health", &[][..], "", 200),
            ("POST", "/nope", &[], "", 404),
            ("GET", "/get", &[], "", 405),
            ("POST", "/get", &[], "", 401),
            ("POST", "/ping", &wrong, "k", 401),
        ] {
            let mut c = open(&s).await;
            let answer = call(&mut c, method, path, headers, body.as_bytes()).await;
            assert_eq!(answer.0, code, "{method} {path}");
            let rest = until_closed(&mut c, SOON).await;
            assert!(rest.is_empty(), "{method} {path}");
        }
        // With the token the connection stays open across requests.
        let mut c = open(&s).await;
        for _ in 0..2 {
            assert_eq!(post(&mut c, "/ping", b"").await, (200, vec![]));
        }
    }

    #[tokio::test]
    async fn idle_keepalive_connection_is_closed_after_the_timeout() {
        let s = server_with(opts().idle_timeout(Some(Duration::from_millis(200))));
        let mut c = open(&s).await;
        assert_eq!(post(&mut c, "/ping", b"").await.0, 200);
        let start = std::time::Instant::now();
        let rest = until_closed(&mut c, SOON).await;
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
        let mut over_tcp = open(&t).await;
        send(&mut over_tcp, Op::Auth, b"s3cret").await;
        assert_eq!(reply(&mut over_tcp).await.0, Status::Ok);
        assert_eq!(h.open_connections(), 1);
        // ...so HTTP is not answered until it closes.
        let mut c = open(&h).await;
        c.write_all(HEALTH.as_bytes()).await.unwrap();
        let early = timeout(Duration::from_millis(300), c.read(&mut [0])).await;
        assert!(early.is_err(), "served while the limit is reached");
        drop(over_tcp);
        let answer = until_closed(&mut c, SOON).await;
        assert!(answer.starts_with(b"HTTP/1.1 200"));
    }

    /// A slot freed at the limit goes to the front end that has waited
    /// longest, not to the one whose listener asks next.
    #[tokio::test]
    async fn freed_slots_go_to_the_front_ends_in_the_order_they_waited() {
        let opts = opts().max_connections(NonZeroUsize::MIN);
        let cache = Arc::new(Cache::for_tests(1 << 20, 1));
        let t = serve_tcp(&cache, opts.clone());
        let h = serve(&cache, opts);
        let mut first = open(&t).await;
        send(&mut first, Op::Auth, b"s3cret").await;
        assert_eq!(reply(&mut first).await.0, Status::Ok);
        // HTTP waits first, then a second TCP connection. The blank line
        // ahead of its request (which a server ignores, RFC 9112 2.2) gets
        // it handed over by the listener (`TCP_DEFER_ACCEPT`).
        let mut over_http = open(&h).await;
        over_http.write_all(b"\r\n").await.unwrap();
        sleep(Duration::from_millis(100)).await;
        let mut second = open(&t).await;
        send(&mut second, Op::Auth, b"s3cret").await;
        sleep(Duration::from_millis(100)).await;
        drop(first);
        let served = timeout(SOON, post(&mut over_http, "/ping", b"")).await;
        assert_eq!(served.expect("HTTP served first").0, 200);
        let early = timeout(Duration::from_millis(300), reply(&mut second)).await;
        assert!(early.is_err(), "served while HTTP holds the slot");
        drop(over_http);
        let served = timeout(SOON, reply(&mut second)).await;
        assert_eq!(served.expect("served once the slot frees up").0, Status::Ok);
    }

    #[tokio::test]
    async fn tls_serves_the_same_api() {
        let s = server_with(opts().tls(Some(crate::tls::testing::server())));
        assert!(s.is_tls());
        let (connector, name) = crate::tls::testing::client();
        let mut c = connector.connect(name, open(&s).await).await.unwrap();
        let set = wire::encode_set(b"k", b"v");
        assert_eq!(post(&mut c, "/set", &set).await.0, 200);
        assert_eq!(post(&mut c, "/get", b"k").await, (200, "v".into()));
        // Plain HTTP to a TLS listener gets no HTTP answer at all.
        let mut plain = open(&s).await;
        plain.write_all(HEALTH.as_bytes()).await.unwrap();
        let rest = until_closed(&mut plain, SOON).await;
        assert!(!rest.starts_with(b"HTTP/"), "{}", rest.escape_ascii());
    }

    #[tokio::test]
    async fn broken_request_is_reported_not_fatal() {
        let s = server();
        let mut c = open(&s).await;
        let refused = last(&mut c, "NOT HTTP\r\n\r\n").await;
        assert!(refused.starts_with("HTTP/1.1 400"), "{refused}");
        let mut c = open(&s).await;
        assert_eq!(call(&mut c, "GET", "/health", &[], b"").await.0, 200);
    }
}
