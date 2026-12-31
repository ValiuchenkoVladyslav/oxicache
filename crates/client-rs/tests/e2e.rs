mod common;

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use oxicache_client::{Batch, Bucket, Cluster, Error, Expiry, Result, Tcp, Tls, Tokens};
use oxicache_server::{Options, Running, Server};
use oxicache_wire::{Op, Status};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use common::{
    any, cache, find_key, frame, listen, opts, read_request, refused, tls_opts, trusting, who,
};

/// A running server; dropping it stops accepting and closes every
/// connection it serves.
struct Served {
    server: Running,
}

impl Served {
    fn bind(addr: SocketAddr, opts: Options) -> Self {
        let server = Server::bind(addr, cache(64, 4), opts).unwrap().start();
        Self { server }
    }

    fn local_addr(&self) -> SocketAddr {
        self.server.local_addr()
    }

    fn open_connections(&self) -> usize {
        self.server.open_connections()
    }

    /// Stop and release the address: the listener is gone when this returns.
    async fn stop(self) -> SocketAddr {
        let addr = self.local_addr();
        tokio::task::spawn_blocking(move || drop(self))
            .await
            .unwrap();
        addr
    }
}

fn serve(opts: Options) -> Served {
    Served::bind(any(), opts)
}

/// A cluster of the one server at `addr`.
async fn connect(addr: SocketAddr, tcp: Tcp) -> Result<Cluster> {
    let builder = Cluster::builder([addr], move |_, _| tcp.clone());
    builder.connect().await
}

async fn start() -> (Served, Cluster) {
    let server = serve(opts());
    let client = connect(server.local_addr(), Tcp::new("t")).await.unwrap();
    (server, client)
}

#[tokio::test]
async fn ping_round_trips() {
    let (_server, client) = start().await;
    client.ping().await.unwrap();
    client.set("k", 1u8).await.unwrap();
    client.ping().await.unwrap();
    assert_eq!(client.get::<u8>("k").await.unwrap(), Some(1));
}

/// The longest keepalive there is means never, and breaks nothing.
#[tokio::test]
async fn a_keepalive_no_clock_can_add_is_never_due() {
    let s = serve(opts());
    let tcp = Tcp::new("t").keepalive(Duration::MAX);
    let client = connect(s.local_addr(), tcp).await.unwrap();
    client.set("k", 1).await.unwrap();
    assert_eq!(client.get::<i32>("k").await.unwrap(), Some(1));
}

#[tokio::test]
async fn keepalive_outlives_the_server_idle_timeout() {
    let idle = Duration::from_secs(1);
    let server = serve(opts().idle_timeout(Some(idle)));
    let addr = server.local_addr();
    // Pinging every 200 ms keeps the connection open across 1.5 s of silence;
    // the margins are wide because a loaded runner can stall timers.
    let quiet = connect(addr, Tcp::new("t").keepalive(Duration::from_millis(200)))
        .await
        .unwrap();
    // The same silence with a heartbeat that never comes due loses the
    // connection, proving the first client survived because of its pings;
    // the next call reconnects transparently.
    let silent = connect(addr, Tcp::new("t").keepalive(Duration::from_secs(60)))
        .await
        .unwrap();
    quiet.set("k", 1u8).await.unwrap();
    silent.set("k", 1u8).await.unwrap();
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(server.open_connections(), 1);
    assert_eq!(quiet.get::<u8>("k").await.unwrap(), Some(1));
    assert_eq!(silent.get::<u8>("k").await.unwrap(), Some(1));
    assert_eq!(server.open_connections(), 2);
    assert_eq!(quiet.reconnects(), 0);
    assert_eq!(silent.reconnects(), 1);
}

#[tokio::test]
async fn get_set_del_over_tcp() {
    let (_server, client) = start().await;
    assert_eq!(client.get::<u32>(b"a").await.unwrap(), None);
    client.set(b"a", 1u32).await.unwrap();
    let mut b = Batch::new();
    b.set(b"b", 2u32).unwrap();
    let a = b.get::<u32>(b"a");
    let bb = b.get::<u32>(b"b");
    let c = b.get::<u32>(b"c");
    let out = client.batch(b).await.unwrap();
    assert_eq!(
        (
            out.get(a).unwrap(),
            out.get(bb).unwrap(),
            out.get(c).unwrap()
        ),
        (Some(1), Some(2), None)
    );
    assert!(client.del(b"a").await.unwrap());
    assert!(!client.del(b"zz").await.unwrap());
    assert_eq!(client.get::<u32>(b"a").await.unwrap(), None);
}

#[tokio::test]
async fn large_values() {
    let (_server, client) = start().await;
    let big = "7".repeat(4 << 20);
    client.set(b"big", big.as_str()).await.unwrap();
    let got = client.get::<String>(b"big").await.unwrap();
    assert_eq!(got.as_deref(), Some(big.as_str()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pipelined_concurrent_calls() {
    let (_server, client) = start().await;
    let tasks: Vec<_> = (0..16)
        .map(|t| {
            let client = client.clone();
            tokio::spawn(async move {
                for i in 0..50 {
                    let k = format!("t{t}-{i}");
                    client.set(k.as_bytes(), k.as_str()).await.unwrap();
                    let got = client.get::<String>(k.as_bytes()).await.unwrap();
                    assert_eq!(got.as_deref(), Some(k.as_str()));
                }
            })
        })
        .collect();
    for t in tasks {
        t.await.unwrap();
    }
}

#[tokio::test]
async fn bad_frame_reports_status() {
    let (server, _client) = start().await;
    let mut raw = TcpStream::connect(server.local_addr()).await.unwrap();
    raw.write_all(&oxicache_wire::encode_header(
        oxicache_wire::Op::Auth as u8,
        1,
    ))
    .await
    .unwrap();
    raw.write_all(b"t").await.unwrap();
    let mut hdr = [0u8; 5];
    raw.read_exact(&mut hdr).await.unwrap();
    let (status, len) = oxicache_wire::decode_header(&hdr);
    assert_eq!(status, Status::Ok as u8);
    raw.read_exact(&mut vec![0; len]).await.unwrap();
    raw.write_all(&oxicache_wire::encode_header(42, 0))
        .await
        .unwrap();
    raw.read_exact(&mut hdr).await.unwrap();
    assert_eq!(
        oxicache_wire::decode_header(&hdr).0,
        Status::UnknownOp as u8
    );
}

#[tokio::test]
async fn token_auth() {
    let server = Server::bind(any(), cache(64, 1), Options::new("s3cret"))
        .unwrap()
        .start();
    let addr = server.local_addr();

    // Wrong (or empty) token: no client comes out of `connect`.
    for wrong in [&b"s3cre"[..], b""] {
        let err = connect(addr, Tcp::new(wrong)).await.err().unwrap();
        assert_eq!(
            err.to_string(),
            "server returned Unauthorized: auth required"
        );
        assert!(refused(&err, Status::Unauthorized));
    }

    // Right token: everything works.
    let c = connect(addr, Tcp::new("s3cret")).await.unwrap();
    c.set(b"a", 1u8).await.unwrap();
    assert_eq!(c.get::<u8>(b"a").await.unwrap(), Some(1));
    assert!(c.del(b"a").await.unwrap());
}

#[tokio::test]
async fn closed_connection_errors() {
    let (server, client) = start().await;
    let addr = server.stop().await;
    // Nothing listens: the call fails with the connect error, and so does a
    // fresh connect.
    let err = client.set(b"x", "y").await.unwrap_err();
    assert!(matches!(err, Error::Io(_) | Error::Closed), "{err}");
    let dead = connect(addr, Tcp::new("t")).await;
    assert!(matches!(dead, Err(Error::Io(_))));
}

/// A scripted server: `handle` runs on its own task for every accepted
/// connection, with that connection's ordinal (0 for the first), so a test
/// can behave differently before and after a reconnect and count accepts.
struct Fake {
    addr: SocketAddr,
    accepts: Arc<AtomicUsize>,
    task: tokio::task::JoinHandle<()>,
}

impl Fake {
    async fn serve<F, Fut>(handle: F) -> Self
    where
        F: Fn(TcpStream, usize) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let (listener, addr) = listen().await;
        let accepts = Arc::new(AtomicUsize::new(0));
        let count = accepts.clone();
        let task = tokio::spawn(async move {
            let handle = Arc::new(handle);
            loop {
                let (s, _) = listener.accept().await.unwrap();
                let n = count.fetch_add(1, Ordering::SeqCst);
                let handle = handle.clone();
                tokio::spawn(async move { handle(s, n).await });
            }
        });
        Self {
            addr,
            accepts,
            task,
        }
    }

    fn accepts(&self) -> usize {
        self.accepts.load(Ordering::SeqCst)
    }

    /// Stop listening; open connections stay up until their handler ends.
    fn stop(&self) {
        self.task.abort();
    }
}

impl Drop for Fake {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Read the client's AUTH frame and accept it, as any server would, and on
/// connection `n` 0 the PING a cluster opens with; a later connection starts
/// with whatever call opened it.
async fn accept(s: &mut TcpStream, n: usize) {
    let (op, _) = read_frame(s).await;
    assert_eq!(op, oxicache_wire::Op::Auth as u8);
    s.write_all(&who(s.local_addr().unwrap())).await.unwrap();
    if n == 0 {
        let (op, _) = read_frame(s).await;
        assert_eq!(op, oxicache_wire::Op::Ping as u8);
        s.write_all(&frame(Status::Ok, b"")).await.unwrap();
    }
}

/// One request frame from the client: its op and body.
async fn read_frame(s: &mut TcpStream) -> (u8, Vec<u8>) {
    read_request(s).await.expect("a whole request")
}

/// The reply to a one-key GET whose value is the MessagePack `1u8`.
fn one_value() -> Vec<u8> {
    let value = rmp_serde::to_vec(&1u8).unwrap();
    frame(Status::Ok, &value)
}

/// A fake that accepts AUTH, answers every later request with `reply`
/// verbatim and then holds the socket open until the `Fake` is dropped.
async fn scripted(reply: Vec<u8>) -> Fake {
    Fake::serve(move |mut s, n| {
        let reply = reply.clone();
        async move {
            accept(&mut s, n).await;
            loop {
                read_frame(&mut s).await;
                s.write_all(&reply).await.unwrap();
            }
        }
    })
    .await
}

/// A fake server that answers the first request correctly and then sends one
/// extra, unsolicited OK frame: the client must not hand it to the next caller,
/// who is answered on a new connection.
#[tokio::test]
async fn unsolicited_frame_closes_connection() {
    let fake = Fake::serve(|mut s, n| async move {
        accept(&mut s, n).await;
        read_frame(&mut s).await;
        if n > 0 {
            return s.write_all(&one_value()).await.unwrap();
        }
        // Legit SET reply and a stray one, in one write so both are in the
        // client's buffer before the next request is issued.
        let ok = oxicache_wire::encode_header(0, 0);
        s.write_all(&[ok, ok].concat()).await.unwrap();
        // Keep the socket open; the client should still fail.
        std::future::pending::<()>().await;
    })
    .await;
    let c = connect(fake.addr, Tcp::new("t")).await.unwrap();
    c.set(b"a", "1").await.unwrap();
    // Without detection this call would receive the stray frame as its own
    // reply and decode an empty body as its value.
    assert_eq!(c.get::<u8>(b"a").await.unwrap(), Some(1));
    assert_eq!(fake.accepts(), 2);
}

#[tokio::test]
async fn invalid_status_byte_closes_connection() {
    let fake = scripted(oxicache_wire::encode_header(9, 0).to_vec()).await;
    let c = connect(fake.addr, Tcp::new("t")).await.unwrap();
    // The next call connects anew: it may be another server by then.
    for n in 1..=2 {
        let err = c.get::<u8>(b"a").await.unwrap_err();
        assert!(matches!(err, Error::InvalidStatus(9)), "{err}");
        assert_eq!(fake.accepts(), n);
    }
    assert_eq!(c.reconnects(), 1);
}

#[tokio::test]
async fn oversized_response_is_reported() {
    let too_big = oxicache_wire::MAX_FRAME + 1;
    let fake = scripted(oxicache_wire::encode_header(0, too_big).to_vec()).await;
    let c = connect(fake.addr, Tcp::new("t")).await.unwrap();
    let err = c.get::<u8>(b"a").await.unwrap_err();
    assert!(
        matches!(err, Error::ResponseTooLarge(n) if n == too_big),
        "{err}"
    );
    // The client closed that connection itself, so the next call may open
    // another; the call that hit the limit is not retried.
    let err = c.get::<u8>(b"a").await.unwrap_err();
    assert!(
        matches!(err, Error::ResponseTooLarge(n) if n == too_big),
        "{err}"
    );
    assert_eq!(fake.accepts(), 2);
    assert_eq!(c.reconnects(), 1);
}

#[tokio::test]
async fn malformed_bodies_are_decode_errors() {
    // As a batch reply: 2521 items announced, none present. As a value: a
    // string of 9 bytes, cut short.
    let bad = frame(Status::Ok, &[0xd9, 9, 0, 0, 0]);
    let fake = scripted(bad).await;
    let c = connect(fake.addr, Tcp::new("t")).await.unwrap();
    let mut b = Batch::new();
    b.get::<u8>(b"a");
    let err = c.batch(b).await.unwrap_err();
    assert!(matches!(err, Error::Decode(_)), "{err}");
    // A value that is not whole MessagePack.
    let err = c.get::<u8>(b"a").await.unwrap_err();
    assert!(matches!(err, Error::Deserialize(_)), "{err}");
    // The connection is fine, only the bodies were not.
    assert_eq!(fake.accepts(), 1);
}

/// The peer closes without reading while a large request is still being
/// written (closing with unread data resets the connection): the write
/// fails, and the next call finds nobody listening and reports it.
#[tokio::test]
async fn write_failure_is_reported() {
    let fake = Fake::serve(|mut s, n| async move {
        accept(&mut s, n).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        drop(s);
    })
    .await;
    let c = connect(fake.addr, Tcp::new("t")).await.unwrap();
    fake.stop();
    let big = "0".repeat(32 << 20);
    // Part of the SET may have gone out, so it is not repeated: the
    // connection's loss is the error. The next call reconnects, is refused,
    // and reports that; nobody accepts again.
    let err = c.set(b"a", big.as_str()).await.unwrap_err();
    assert!(matches!(err, Error::Closed), "{err}");
    let err = c.get::<u8>(b"a").await.unwrap_err();
    assert!(matches!(err, Error::Io(_)), "{err}");
    assert_eq!(fake.accepts(), 1);
}

#[tokio::test]
async fn a_lost_heartbeat_does_not_reconnect_by_itself() {
    // Connection 0 hangs up on its first request, the PING; later ones
    // answer.
    let fake = Fake::serve(|mut s, n| async move {
        accept(&mut s, n).await;
        loop {
            let (op, _) = read_frame(&mut s).await;
            if n == 0 {
                assert_eq!(op, oxicache_wire::Op::Ping as u8);
                return;
            }
            s.write_all(&one_value()).await.unwrap();
        }
    })
    .await;
    let c = connect(
        fake.addr,
        Tcp::new("t").keepalive(Duration::from_millis(20)),
    )
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(fake.accepts(), 1);
    assert_eq!(c.reconnects(), 0);
    // The next call is what reconnects.
    assert_eq!(c.get::<u8>("a").await.unwrap(), Some(1));
    assert_eq!(fake.accepts(), 2);
    assert_eq!(c.reconnects(), 1);
}

/// A fake whose first connection hangs up on its first request and which
/// then drops every further connection on accept: reconnects fail with the
/// server "down", and every attempt shows up in the accept count.
async fn goes_down() -> Fake {
    Fake::serve(|mut s, n| async move {
        if n == 0 {
            accept(&mut s, n).await;
            read_frame(&mut s).await;
        }
    })
    .await
}

#[tokio::test]
async fn concurrent_callers_share_one_failed_attempt() {
    let fake = goes_down().await;
    let c = connect(fake.addr, Tcp::new("t")).await.unwrap();
    // The in-flight call's retry is the first attempt (accept 1).
    let err = c.ping().await.unwrap_err();
    assert!(matches!(err, Error::Closed), "{err}");
    assert_eq!(fake.accepts(), 2);
    // Eight callers at once: one attempt, one backoff wait, one failure
    // reported to all of them — not eight connects with growing waits.
    let t = std::time::Instant::now();
    let callers: Vec<_> = (0..8)
        .map(|_| {
            let c = c.clone();
            tokio::spawn(async move { c.ping().await })
        })
        .collect();
    for caller in callers {
        let err = caller.await.unwrap().unwrap_err();
        assert!(matches!(err, Error::Closed), "{err}");
    }
    assert!(
        t.elapsed() < Duration::from_millis(500),
        "{:?}",
        t.elapsed()
    );
    assert_eq!(fake.accepts(), 3);
    assert_eq!(c.reconnects(), 0);
}

#[tokio::test]
async fn a_call_arriving_during_the_backoff_joins_the_attempt() {
    let fake = goes_down().await;
    let c = connect(fake.addr, Tcp::new("t")).await.unwrap();
    c.ping().await.unwrap_err();
    // The backoff clock starts at that failure: the next attempt is no
    // sooner than 100 ms after it. A call 20 ms into the wait neither fails
    // fast nor connects on its own; it fails with the attempt. The clock is
    // anchored here, not after the sleep, so a stretched sleep on a loaded
    // machine cannot shrink the asserted window.
    let failed = std::time::Instant::now();
    assert_eq!(fake.accepts(), 2);
    let early = tokio::spawn({
        let c = c.clone();
        async move { c.ping().await }
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    let err = c.ping().await.unwrap_err();
    assert!(matches!(err, Error::Closed), "{err}");
    assert!(
        failed.elapsed() >= Duration::from_millis(90),
        "{:?}",
        failed.elapsed()
    );
    assert!(matches!(early.await.unwrap().unwrap_err(), Error::Closed));
    assert_eq!(fake.accepts(), 3);
}

#[tokio::test]
async fn a_desync_during_reconnect_auth_is_a_loss() {
    // Connection 0 hangs up on the first GET; the next answers AUTH with a stray
    // frame followed by the real reply, and later ones as they should.
    let fake = Fake::serve(|mut s, n| async move {
        if n == 0 {
            accept(&mut s, n).await;
            read_frame(&mut s).await;
            return;
        }
        if n > 1 {
            accept(&mut s, n).await;
            read_frame(&mut s).await;
            return s.write_all(&one_value()).await.unwrap();
        }
        let (op, _) = read_frame(&mut s).await;
        assert_eq!(op, oxicache_wire::Op::Auth as u8);
        // One write, so both frames reach the client's reader together: AUTH
        // takes the stray frame and the real reply arrives with nothing
        // waiting for it. Sent apart, the retried GET could be queued in
        // between and take the reply instead, a shift that ordered matching
        // cannot detect.
        let who = who(s.local_addr().unwrap());
        s.write_all(&[&*who, &who].concat()).await.unwrap();
        std::future::pending::<()>().await;
    })
    .await;
    let c = connect(fake.addr, Tcp::new("t")).await.unwrap();
    // It is repeated once, and not again.
    let err = c.get::<u8>("a").await.unwrap_err();
    assert!(matches!(err, Error::Closed), "{err}");
    assert_eq!(fake.accepts(), 2);
    assert_eq!(c.get::<u8>("a").await.unwrap(), Some(1));
    assert_eq!(fake.accepts(), 3);
}

#[tokio::test]
async fn server_restart_is_repaired_by_the_next_call() {
    let (server, client) = start().await;
    client.set("k", 1u8).await.unwrap();
    let addr = server.stop().await;
    // Down: the call fails with a connection error, not a protocol one.
    let err = client.get::<u8>("k").await.unwrap_err();
    assert!(matches!(err, Error::Io(_) | Error::Closed), "{err}");
    let server = Served::bind(addr, opts());
    assert_eq!(server.local_addr(), addr);
    // Back: the next call reconnects (the cache is new, so the key is gone).
    assert_eq!(client.get::<u8>("k").await.unwrap(), None);
    client.set("k", 2u8).await.unwrap();
    assert_eq!(client.get::<u8>("k").await.unwrap(), Some(2));
    assert_eq!(client.reconnects(), 1);
    assert_eq!(server.open_connections(), 1);
}

/// A fake that hangs up on the first GET of connection 0 and answers it on
/// every later connection: an in-flight call is re-issued once.
async fn hangs_up_once() -> Fake {
    Fake::serve(|mut s, n| async move {
        accept(&mut s, n).await;
        loop {
            read_frame(&mut s).await;
            if n == 0 {
                return; // drop with the request unanswered
            }
            s.write_all(&one_value()).await.unwrap();
        }
    })
    .await
}

#[tokio::test]
async fn in_flight_calls_are_retried_once() {
    let fake = hangs_up_once().await;
    let c = connect(fake.addr, Tcp::new("t")).await.unwrap();
    // Two concurrent calls lost together share the one reconnect.
    let (a, b) = tokio::join!(c.get::<u8>("a"), c.get::<u8>("b"));
    assert_eq!(a.unwrap(), Some(1));
    assert_eq!(b.unwrap(), Some(1));
    assert_eq!(fake.accepts(), 2);
    assert_eq!(c.reconnects(), 1);
}

/// What the server may have done is not done again on the next connection: a
/// repeated INCR would count twice.
#[tokio::test]
async fn sent_writes_are_not_repeated() {
    let fake = hangs_up_once().await;
    let c = connect(fake.addr, Tcp::new("t")).await.unwrap();
    let err = c.incr("a", 1).await.unwrap_err();
    assert!(matches!(err, Error::Closed), "{err}");
    assert_eq!(fake.accepts(), 1, "not re-issued");
    // Nor is a take, which may have taken its tokens.
    let taken = hangs_up_once().await;
    let t = connect(taken.addr, Tcp::new("t")).await.unwrap();
    let bucket = [Bucket::new("a", 1, Duration::from_secs(1))];
    let err = t.take_tokens(&bucket).await.unwrap_err();
    assert!(matches!(err, Error::Closed), "{err}");
    assert_eq!(taken.accepts(), 1, "not re-issued");
    // The next call reconnects as usual.
    assert_eq!(c.get::<u8>("a").await.unwrap(), Some(1));
    assert_eq!(fake.accepts(), 2);
}

#[tokio::test]
async fn a_retried_call_is_not_retried_again() {
    let fake = Fake::serve(|mut s, n| async move {
        accept(&mut s, n).await;
        read_frame(&mut s).await;
        // Every connection hangs up on its first request.
    })
    .await;
    let c = connect(fake.addr, Tcp::new("t")).await.unwrap();
    let err = c.get::<u8>("a").await.unwrap_err();
    assert!(matches!(err, Error::Closed), "{err}");
    assert_eq!(fake.accepts(), 2);
    assert_eq!(c.reconnects(), 1);
}

/// The ops of every batch a server was sent.
type Batches = Arc<parking_lot::Mutex<Vec<Vec<Op>>>>;

/// A fake that answers batches, with a miss for each item, but does what `lose` does
/// with the first `lost` of them.
async fn loses<Fut>(lost: usize, lose: fn(TcpStream) -> Fut) -> (Fake, Batches)
where
    Fut: Future<Output = ()> + Send + 'static,
{
    let batches = Batches::default();
    let seen = batches.clone();
    let fake = Fake::serve(move |mut s, n| {
        let seen = seen.clone();
        async move {
            accept(&mut s, n).await;
            while let Some((op, body)) = read_request(&mut s).await {
                assert_eq!(op, Op::Batch as u8);
                let items = oxicache_wire::frames(&body).unwrap();
                let ops: Vec<_> = items.map(|(op, _)| Op::from_u8(op).unwrap()).collect();
                let mut replies = (ops.len() as u32).to_le_bytes().to_vec();
                replies.extend(frame(Status::NotFound, b"").repeat(ops.len()));
                let nth = {
                    let mut seen = seen.lock();
                    seen.push(ops);
                    seen.len()
                };
                if nth <= lost {
                    return lose(s).await;
                }
                s.write_all(&frame(Status::Ok, &replies)).await.unwrap();
            }
        }
    })
    .await;
    (fake, batches)
}

async fn hang_up(_: TcpStream) {}

async fn say_nothing(_held: TcpStream) {
    std::future::pending().await
}

/// A batch that changes nothing is a read, and is sent again as one is: once, and
/// not to a server that fell silent.
#[tokio::test]
async fn a_batch_of_reads_is_sent_again_once() {
    let reads = || {
        let mut b = Batch::new();
        let slots = (b.get::<u8>("a"), b.ttl("a"));
        (b, slots)
    };
    let sent = vec![Op::Get, Op::Ttl];

    let (fake, batches) = loses(1, hang_up).await;
    let c = connect(fake.addr, Tcp::new("t")).await.unwrap();
    let (b, (value, left)) = reads();
    let out = c.batch(b).await.unwrap();
    assert_eq!(out.get(value).unwrap(), None);
    assert_eq!(out.get(left).unwrap(), None);
    assert_eq!(*batches.lock(), [sent.clone(), sent.clone()]);
    assert_eq!((fake.accepts(), c.reconnects()), (2, 1));

    let (fake, batches) = loses(usize::MAX, hang_up).await;
    let c = connect(fake.addr, Tcp::new("t")).await.unwrap();
    let err = c.batch(reads().0).await.unwrap_err();
    assert!(matches!(err, Error::Closed), "{err}");
    assert_eq!(*batches.lock(), [sent.clone(), sent.clone()]);

    let (fake, batches) = loses(1, say_nothing).await;
    let silence = Duration::from_millis(200);
    let tcp = Tcp::new("t").silence(silence);
    let c = connect(fake.addr, tcp).await.unwrap();
    let err = c.batch(reads().0).await.unwrap_err();
    assert!(matches!(err, Error::Closed), "{err}");
    assert_eq!(*batches.lock(), [sent]);
}

/// One with anything else in it is not: that may have been done.
#[tokio::test]
async fn a_batch_that_is_not_all_reads_is_not_repeated() {
    let sec = Duration::from_secs(1);
    let others: [fn(&mut Batch, Duration); 10] = [
        |b, _| _ = b.set("k", 1).unwrap(),
        |b, ttl| _ = b.set_ex("k", 1, ttl).unwrap(),
        |b, ttl| _ = b.set_ex_early("k", 1, ttl, ttl).unwrap(),
        |b, _| _ = b.add("k", 1).unwrap(),
        |b, _| _ = b.del("k"),
        |b, _| _ = b.getdel::<u8>("k"),
        |b, ttl| _ = b.expire("k", ttl),
        |b, _| _ = b.persist("k"),
        |b, _| _ = b.incr("k", 1),
        |b, _| _ = b.decr("k", 1),
    ];
    for other in others {
        let (fake, batches) = loses(1, hang_up).await;
        let c = connect(fake.addr, Tcp::new("t")).await.unwrap();
        let mut b = Batch::new();
        b.get::<u8>("k");
        other(&mut b, sec);
        let err = c.batch(b).await.unwrap_err();
        assert!(matches!(err, Error::Closed), "{err}");
        let mut batches = std::mem::take(&mut *batches.lock());
        let sent = batches.remove(0);
        assert_eq!((sent.len(), sent[0]), (2, Op::Get));
        // An update is made up for by a DEL.
        batches.retain(|ops| *ops != [Op::Del]);
        assert_eq!(batches, [[]; 0], "{sent:?}");
    }
}

/// Each server's share of a batch is one by itself: that of the server that is lost
/// is all reads here.
#[tokio::test]
async fn a_share_that_is_all_reads_is_sent_again() {
    let (lost, first) = loses(1, hang_up).await;
    let (stays, second) = loses(0, hang_up).await;
    let c = Cluster::connect([lost.addr, stays.addr], "t")
        .await
        .unwrap();
    let on = |fake: &Fake| find_key(|k| c.node_for(k) == fake.addr.to_string());
    let mut b = Batch::new();
    let read = b.get::<u8>(on(&lost));
    let removed = b.del(on(&stays));
    let out = c.batch(b).await.unwrap();
    assert_eq!(out.get(read).unwrap(), None);
    assert!(!out.get(removed).unwrap());
    assert_eq!(*first.lock(), [[Op::Get], [Op::Get]]);
    assert_eq!(*second.lock(), [[Op::Del]]);
}

#[tokio::test]
async fn a_refused_token_is_tried_again() {
    let fake = Fake::serve(|mut s, n| async move {
        if n == 0 || n > 2 {
            accept(&mut s, n).await;
            if n > 2 {
                read_frame(&mut s).await;
                s.write_all(&one_value()).await.unwrap();
            }
            return; // hang up right after AUTH: the token was rotated
        }
        read_frame(&mut s).await;
        s.write_all(&frame(Status::Unauthorized, b"auth required"))
            .await
            .unwrap();
    })
    .await;
    let c = connect(fake.addr, Tcp::new("t")).await.unwrap();
    for n in 2..=3 {
        let err = c.get::<u8>("a").await.unwrap_err();
        assert!(refused(&err, Status::Unauthorized), "{err}");
        assert_eq!(fake.accepts(), n);
    }
    // It is right again.
    assert_eq!(c.get::<u8>("a").await.unwrap(), Some(1));
    assert_eq!(c.reconnects(), 1);
}

#[tokio::test]
async fn status_errors_do_not_reconnect() {
    let fake = Fake::serve(|mut s, n| async move {
        accept(&mut s, n).await;
        read_frame(&mut s).await;
        s.write_all(&frame(Status::BadRequest, b"nope"))
            .await
            .unwrap();
        loop {
            read_frame(&mut s).await;
            s.write_all(&frame(Status::Ok, b"")).await.unwrap();
        }
    })
    .await;
    let c = connect(fake.addr, Tcp::new("t")).await.unwrap();
    let err = c.set("a", 1u8).await.unwrap_err();
    assert!(refused(&err, Status::BadRequest), "{err}");
    c.set("a", 1u8).await.unwrap();
    assert_eq!(fake.accepts(), 1);
    assert_eq!(c.reconnects(), 0);
}

#[tokio::test]
async fn failed_reconnects_back_off() {
    let fake = Fake::serve(|mut s, n| async move {
        accept(&mut s, n).await;
        // Hang up at once, and the listener goes too (see below).
    })
    .await;
    let c = connect(fake.addr, Tcp::new("t")).await.unwrap();
    fake.stop();
    // The first attempt is immediate and refused; each failure starts the
    // next backoff step (100 ms, then 200 ms). Each step's clock is anchored
    // before the call whose failure starts it, so a loaded machine can only
    // lengthen what is measured.
    let mut before = std::time::Instant::now();
    let err = c.ping().await.unwrap_err();
    assert!(matches!(err, Error::Io(_) | Error::Closed), "{err}");
    for wait in [100, 200] {
        let next = std::time::Instant::now();
        let err = c.ping().await.unwrap_err();
        assert!(matches!(err, Error::Io(_)), "{err}");
        assert!(
            before.elapsed() >= Duration::from_millis(wait),
            "{:?}",
            before.elapsed()
        );
        before = next;
    }
    assert_eq!(c.reconnects(), 0);
}

#[tokio::test]
async fn tls_round_trips_and_reconnects() {
    let server = serve(tls_opts());
    let addr = server.local_addr();
    let client = connect(addr, Tcp::new("t").tls(trusting("127.0.0.1")))
        .await
        .unwrap();
    client.set("k", "v").await.unwrap();
    assert_eq!(
        client.get::<String>("k").await.unwrap().as_deref(),
        Some("v")
    );
    // A restart is a new handshake as well as a new AUTH.
    let addr = server.stop().await;
    let server = Served::bind(addr, tls_opts());
    assert_eq!(client.get::<String>("k").await.unwrap(), None);
    assert_eq!(client.reconnects(), 1);
    assert_eq!(server.open_connections(), 1);
}

#[tokio::test]
async fn tls_refuses_an_untrusted_server() {
    let server = serve(tls_opts());
    let addr = server.local_addr();
    // The certificate is for localhost / 127.0.0.1, not this name.
    let err = connect(addr, Tcp::new("t").tls(trusting("example.com")))
        .await
        .err()
        .unwrap();
    assert!(matches!(err, Error::Io(_)), "{err}");
    assert!(
        err.to_string().contains("certificate") || err.to_string().contains("Name"),
        "{err}"
    );
    // A plain client against a TLS server gets no protocol answer.
    let err = connect(addr, Tcp::new("t")).await.err().unwrap();
    assert!(matches!(err, Error::Closed | Error::Io(_)), "{err}");
    // And a TLS client against a plain server does not get through either.
    let plain = serve(opts());
    let err = connect(plain.local_addr(), Tcp::new("t").tls(trusting("localhost")))
        .await
        .err()
        .unwrap();
    assert!(matches!(err, Error::Io(_)), "{err}");
    // Nor does a CA file that is not there, or that has no certificate in it.
    for path in [
        "/nonexistent/ca.pem",
        concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml"),
    ] {
        let err = Tls::trusting(std::path::Path::new(path)).unwrap_err();
        assert!(matches!(err, Error::Pem { .. }), "{err}");
    }
}

/// A value written with a TTL reads back until the TTL runs out and is
/// missing after; one written without keeps. The margins are wide because
/// a loaded runner can stall timers.
#[tokio::test]
async fn set_ex_expires() {
    let (_server, client) = start().await;
    client
        .set("short", 1u8)
        .ex(Duration::from_millis(150))
        .await
        .unwrap();
    client
        .set("long", 2u8)
        .ex(Duration::from_secs(3600))
        .await
        .unwrap();
    client.set("plain", 3u8).await.unwrap();
    // Below a millisecond rounds up rather than meaning "no expiry".
    client.set("tiny", 4u8).ex(Duration::ZERO).await.unwrap();
    assert_eq!(client.get::<u8>("short").await.unwrap(), Some(1));
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(client.get::<u8>("short").await.unwrap(), None);
    assert_eq!(client.get::<u8>("tiny").await.unwrap(), None);
    assert_eq!(client.get::<u8>("long").await.unwrap(), Some(2));
    assert_eq!(client.get::<u8>("plain").await.unwrap(), Some(3));
    assert!(!client.del("short").await.unwrap(), "expired is not there");

    let mut b = Batch::new();
    let a = b.set_ex("a", "x", Duration::from_millis(150)).unwrap();
    let p = b.set("p", "y").unwrap();
    let read = b.get::<String>("a");
    let out = client.batch(b).await.unwrap();
    out.get(a).unwrap();
    out.get(p).unwrap();
    assert_eq!(out.get(read).unwrap().as_deref(), Some("x"));
    tokio::time::sleep(Duration::from_millis(400)).await;
    let mut b = Batch::new();
    let (a, p) = (b.get::<String>("a"), b.get::<String>("p"));
    let out = client.batch(b).await.unwrap();
    assert_eq!(out.get(a).unwrap(), None);
    assert_eq!(out.get(p).unwrap().as_deref(), Some("y"));
}

/// A value written with early refresh reads back far from its deadline,
/// is now and then missing near it while it is still stored, and is gone
/// after; a zero window is a plain TTL. Alone and in a batch.
#[tokio::test]
async fn set_ex_early_misses_some_reads_near_the_deadline() {
    let (_server, client) = start().await;
    let hour = Duration::from_secs(3600);
    client
        .set("far", 1u8)
        .ex(hour)
        .early(Duration::from_millis(10))
        .await
        .unwrap();
    // Every read is within a window of the deadline: most miss.
    client
        .set("near", 2u8)
        .ex(hour / 1000)
        .early(hour)
        .await
        .unwrap();
    client
        .set("none", 3u8)
        .ex(hour)
        .early(Duration::ZERO)
        .await
        .unwrap();
    let mut b = Batch::new();
    let s = b.set_ex_early("b", 4u8, hour / 1000, hour).unwrap();
    client.batch(b).await.unwrap().get(s).unwrap();
    let (mut far, mut near, mut none, mut batched) = (0, 0, 0, 0);
    for _ in 0..50 {
        far += client.get::<u8>("far").await.unwrap().is_some() as u32;
        near += client.get::<u8>("near").await.unwrap().is_some() as u32;
        none += client.get::<u8>("none").await.unwrap().is_some() as u32;
        let mut b = Batch::new();
        let g = b.get::<u8>("b");
        batched += client.batch(b).await.unwrap().get(g).unwrap().is_some() as u32;
    }
    assert_eq!((far, none), (50, 50));
    assert!(near < 25 && batched < 25, "{near} and {batched} hits of 50");
}

/// A request the server would refuse (closing the connection under every
/// other call on it) is refused before it is sent.
#[tokio::test]
async fn oversized_requests_are_refused_locally() {
    let (_server, client) = start().await;
    let big = "7".repeat(oxicache_wire::MAX_FRAME);
    let err = client.set("k", big.as_str()).await.unwrap_err();
    assert!(matches!(err, Error::RequestTooLarge(_)), "{err}");
    let mut b = Batch::new();
    b.set("k", big.as_str()).unwrap();
    let err = client.batch(b).await.unwrap_err();
    assert!(matches!(err, Error::RequestTooLarge(_)), "{err}");
    // The connection was never touched.
    client.set("k", 1u8).await.unwrap();
    assert_eq!(client.get::<u8>("k").await.unwrap(), Some(1));
    assert_eq!(client.reconnects(), 0);
}

/// A call dropped after its request was queued, as a timeout drops it,
/// leaves the connection in step: its answer is read and discarded, and
/// every later call gets its own.
#[tokio::test]
async fn a_dropped_call_does_not_shift_later_answers() {
    let (_server, c) = start().await;
    c.set(b"a", 1u64).await.unwrap();
    c.set(b"b", 2u64).await.unwrap();
    for _ in 0..100 {
        // Polled once, so its request is queued, then dropped unanswered.
        tokio::select! {
            biased;
            _ = c.get::<u64>(b"a") => {}
            () = std::future::ready(()) => {}
        }
        assert_eq!(c.get::<u64>(b"b").await.unwrap(), Some(2));
        let _ = tokio::time::timeout(Duration::ZERO, c.set(b"a", 1u64)).await;
        assert_eq!(c.get::<u64>(b"b").await.unwrap(), Some(2));
    }
}

#[tokio::test]
async fn leases_hand_a_miss_to_one_caller() {
    use oxicache_client::Lease;
    let (_server, client) = start().await;
    let lease = Duration::from_secs(10);
    let Lease::Won(token) = client.get::<u32>("k").lease(lease).await.unwrap() else {
        panic!("first miss wins the lease")
    };
    assert!(matches!(
        client.get::<u32>("k").lease(lease).await.unwrap(),
        Lease::Wait(_)
    ));
    assert!(
        client
            .set("k", 7u32)
            .ex(Duration::from_secs(60))
            .lease(token)
            .await
            .unwrap()
    );
    assert_eq!(
        client.get::<u32>("k").lease(lease).await.unwrap(),
        Lease::Hit(7)
    );
    assert!(
        !client.set("k", 8u32).lease(token).await.unwrap(),
        "used up"
    );

    // A delete while the value is being computed turns the refill away.
    let Lease::Won(token) = client.get::<u32>("j").lease(lease).await.unwrap() else {
        panic!()
    };
    assert!(!client.del("j").await.unwrap());
    assert!(!client.set("j", 1u32).lease(token).await.unwrap());
    assert_eq!(client.get::<u32>("j").await.unwrap(), None);
}

/// With an early refresh window, a read near the deadline wins the lease
/// while the entry is still there, and the other readers keep reading it.
#[tokio::test]
async fn a_read_in_the_early_window_wins_the_lease() {
    use oxicache_client::Lease;
    let (_server, client) = start().await;
    // A window five times the TTL: a read draws a refresh with probability
    // over 2/3 throughout.
    client
        .set("early", 1u32)
        .ex(Duration::from_secs(2))
        .early(Duration::from_secs(10))
        .await
        .unwrap();
    let mut won = None;
    for _ in 0..50 {
        match client
            .get::<u32>("early")
            .lease(Duration::from_secs(10))
            .await
            .unwrap()
        {
            Lease::Hit(1) => {}
            Lease::Won(t) => {
                won = Some(t);
                break;
            }
            other => panic!("{other:?}"),
        }
    }
    let token = won.expect("no read drew an early refresh: the window was not stored");
    // The lease is out: everyone else reads the current value.
    for _ in 0..20 {
        assert_eq!(
            client
                .get::<u32>("early")
                .lease(Duration::from_secs(10))
                .await
                .unwrap(),
            Lease::Hit(1)
        );
    }
    assert!(
        client
            .set("early", 2u32)
            .ex(Duration::from_secs(60))
            .early(Duration::from_millis(1))
            .lease(token)
            .await
            .unwrap()
    );
    assert_eq!(client.get::<u32>("early").await.unwrap(), Some(2));
}

/// ADD stores only into a missing key: a lock, taken by one of many racing
/// callers, held until it is deleted or its TTL runs out.
#[tokio::test]
async fn add_stores_only_into_a_missing_key() {
    let (_server, client) = start().await;
    let ttl = Duration::from_secs(60);
    assert!(client.set("lock", "a").ex(ttl).if_absent().await.unwrap());
    assert!(!client.set("lock", "b").ex(ttl).if_absent().await.unwrap());
    assert_eq!(
        client.get::<String>("lock").await.unwrap().as_deref(),
        Some("a")
    );
    assert!(client.del("lock").await.unwrap());
    assert!(client.set("lock", "b").if_absent().await.unwrap());

    // Of many racing callers, exactly one wins.
    let mut tries = tokio::task::JoinSet::new();
    for i in 0..32u32 {
        let c = client.clone();
        tries.spawn(async move { c.set("race", i).ex(ttl).if_absent().await.unwrap() });
    }
    let won = tries.join_all().await.into_iter().filter(|&w| w).count();
    assert_eq!(won, 1);

    // A lock with a TTL frees itself.
    assert!(
        client
            .set("short", 1u8)
            .ex(Duration::from_millis(50))
            .if_absent()
            .await
            .unwrap()
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(client.set("short", 2u8).if_absent().await.unwrap());
    assert_eq!(client.get::<u8>("short").await.unwrap(), Some(2));

    // In a batch, each answers in order and sees the ones before it.
    let mut b = Batch::new();
    let first = b.add("batched", 1u8).unwrap();
    let second = b.add_ex("batched", 2u8, ttl).unwrap();
    let gone = b.del("batched");
    let third = b
        .add_ex_early("batched", 3u8, ttl, Duration::from_millis(1))
        .unwrap();
    let out = client.batch(b).await.unwrap();
    assert!(out.get(first).unwrap());
    assert!(!out.get(second).unwrap());
    assert!(out.get(gone).unwrap());
    assert!(out.get(third).unwrap());
    assert_eq!(client.get::<u8>("batched").await.unwrap(), Some(3));
}

/// EXPIRE, PERSIST and TTL change and read a key's expiry and keep its
/// value, alone and in a batch.
#[tokio::test]
async fn take_tokens() {
    let (_server, client) = start().await;
    let minute = Duration::from_secs(60);
    let buckets = [
        Bucket::new("user", 3, minute),
        Bucket::new(b"ip", 2, minute),
    ];
    let taken = |remaining: [u32; 2]| Tokens::Taken {
        remaining: remaining.into(),
    };
    assert_eq!(client.take_tokens(&buckets).await.unwrap(), taken([2, 1]));
    // One server holds every bucket: a route changes nothing.
    let routed = client.take_tokens(&buckets).route("limit").await.unwrap();
    assert_eq!(routed, taken([1, 0]));
    let r = client.take_tokens(&buckets).await.unwrap();
    assert!(!r.allowed());
    match r {
        Tokens::Refused {
            retry_after,
            refused_by,
            remaining,
        } => {
            assert!(retry_after <= minute && retry_after > minute / 2);
            assert_eq!((refused_by, remaining), (1, vec![1, 0]));
        }
        other => panic!("{other:?}"),
    }
    // The bucket is an entry: deleted, it is full again.
    assert!(client.del("ip").await.unwrap());
    assert_eq!(client.take_tokens(&buckets).await.unwrap(), taken([0, 1]));

    // A refill waits no longer than it says.
    let quick = [Bucket::new("quick", 1, Duration::from_millis(200))];
    assert!(client.take_tokens(&quick).await.unwrap().allowed());
    let Tokens::Refused { retry_after, .. } = client.take_tokens(&quick).await.unwrap() else {
        panic!("the one token is taken");
    };
    tokio::time::sleep(retry_after).await;
    assert!(client.take_tokens(&quick).await.unwrap().allowed());

    // What is no limit at all is refused before it is sent,
    for bad in [
        &[][..],
        &[Bucket::new("k", 1, minute); 17],
        &[Bucket::new("k", 0, minute)],
        &[Bucket::new("k", 1, Duration::ZERO)],
    ] {
        let e = client.take_tokens(bad).await.unwrap_err();
        assert!(matches!(e, Error::Buckets(_)), "{bad:?}: {e:?}");
    }
    // and by the server a key that holds something else, and what is out of bounds.
    client.set("v", 1).await.unwrap();
    for bad in [
        &[Bucket::new("v", 1, minute)][..],
        &[Bucket::new("k", 1, Duration::MAX)],
        &[Bucket::new("k", 1, minute); 2],
    ] {
        match client.take_tokens(bad).await {
            Err(Error::Status { status, .. }) => assert_eq!(status, Status::BadRequest),
            other => panic!("{bad:?}: {other:?}"),
        }
    }
    assert_eq!(client.get::<i32>("v").await.unwrap(), Some(1));
}

/// Of many callers at once exactly as many pass as the bucket holds.
#[tokio::test]
async fn racing_callers_share_a_bucket() {
    let (_server, client) = start().await;
    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..200 {
        let client = client.clone();
        tasks.spawn(async move {
            let own = format!("user:{i}");
            let hour = Duration::from_secs(3600);
            let buckets = [Bucket::new("all", 50, hour), Bucket::new(&own, 1, hour)];
            client.take_tokens(&buckets).await.unwrap().allowed()
        });
    }
    let allowed = tasks.join_all().await.into_iter().filter(|&a| a).count();
    assert_eq!(allowed, 50);
}

#[tokio::test]
async fn expire_persist_and_ttl() {
    let (_server, client) = start().await;
    let hour = Duration::from_secs(3600);
    assert!(!client.expire("k", hour).await.unwrap());
    assert!(!client.persist("k").await.unwrap());
    assert_eq!(client.ttl("k").await.unwrap(), None);
    client.set("k", 7u32).await.unwrap();
    assert_eq!(client.ttl("k").await.unwrap(), Some(Expiry::Never));
    assert!(client.expire("k", hour).await.unwrap());
    match client.ttl("k").await.unwrap() {
        Some(Expiry::In(left)) => assert!(left <= hour && left > hour / 2, "{left:?}"),
        other => panic!("{other:?}"),
    }
    assert!(client.persist("k").await.unwrap());
    assert_eq!(client.ttl("k").await.unwrap(), Some(Expiry::Never));
    // A short TTL given in place expires the key; the value was kept until then.
    assert!(client.expire("k", Duration::from_millis(50)).await.unwrap());
    assert_eq!(client.get::<u32>("k").await.unwrap(), Some(7));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(client.get::<u32>("k").await.unwrap(), None);
    assert!(!client.persist("k").await.unwrap());

    let mut b = Batch::new();
    b.set("b", 1u8).unwrap();
    let expired = b.expire("b", hour);
    let left = b.ttl("b");
    let persisted = b.persist("b");
    let never = b.ttl("b");
    let missing = b.ttl("missing");
    let out = client.batch(b).await.unwrap();
    assert!(out.get(expired).unwrap());
    assert!(matches!(out.get(left).unwrap(), Some(Expiry::In(_))));
    assert!(out.get(persisted).unwrap());
    assert_eq!(out.get(never).unwrap(), Some(Expiry::Never));
    assert_eq!(out.get(missing).unwrap(), None);
}

/// INCR and DECR count from nothing, on what a set stored, and in a batch; a get
/// reads the counter as any integer.
#[tokio::test]
async fn incr_and_decr() {
    let (_server, client) = start().await;
    let hour = Duration::from_secs(3600);
    assert_eq!(client.incr("n", 1).await.unwrap(), 1);
    assert_eq!(client.decr("n", 300).await.unwrap(), -299);
    assert_eq!(client.get::<i64>("n").await.unwrap(), Some(-299));
    assert_eq!(client.ttl("n").await.unwrap(), Some(Expiry::Never));
    for (stored, sum) in [
        (0i64, 1),
        (127, 128),
        (u32::MAX.into(), 1 << 32),
        (-129, -128),
    ] {
        client.set("n", stored).await.unwrap();
        assert_eq!(client.incr("n", 1).await.unwrap(), sum);
        assert_eq!(client.get::<i64>("n").await.unwrap(), Some(sum));
    }
    // Only a counter it makes gets the TTL.
    assert_eq!(client.incr("n", 0).ex(hour).await.unwrap(), -128);
    assert_eq!(client.ttl("n").await.unwrap(), Some(Expiry::Never));
    assert_eq!(client.incr("w", 1).ex(hour).await.unwrap(), 1);
    assert!(matches!(
        client.ttl("w").await.unwrap(),
        Some(Expiry::In(_))
    ));

    client.set("s", "5").await.unwrap();
    client.set("max", i64::MAX).await.unwrap();
    for key in ["s", "max"] {
        match client.incr(key, 1).await {
            Err(Error::Status { status, .. }) => assert_eq!(status, Status::BadRequest),
            other => panic!("{key}: {other:?}"),
        }
    }
    assert_eq!(client.get::<String>("s").await.unwrap().unwrap(), "5");

    let mut b = Batch::new();
    let first = b.incr_ex("b", 2, hour);
    let refused = b.incr("s", 1);
    let second = b.incr("b", 2);
    let left = b.ttl("b");
    let down = b.decr("b", 5);
    let made = b.decr_ex("d", 1, hour);
    let its = b.ttl("d");
    let out = client.batch(b).await.unwrap();
    assert_eq!(out.get(down).unwrap(), -1);
    assert_eq!(out.get(made).unwrap(), -1);
    assert!(matches!(out.get(its).unwrap(), Some(Expiry::In(_))));
    assert_eq!(out.get(first).unwrap(), 2);
    assert!(out.get(refused).is_err());
    assert_eq!(out.get(second).unwrap(), 4);
    assert!(matches!(out.get(left).unwrap(), Some(Expiry::In(_))));
}
