//! `oxicache-cli`: get, set, add, del, getdel, expire, persist, ttl, incr, decr and a load
//! test against an oxicache server,
//! built on the `oxicache-client` library, and its stats from the HTTP
//! listener's `/metrics`.

use std::borrow::Cow;
use std::fmt::Display;
use std::io::{IsTerminal, Write};
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::{Duration, Instant};

use clap::builder::RangedU64ValueParser;
use clap::{Parser, Subcommand};
use oxicache_client::{Batch, Cluster, Expiry, Reply, ServerName, Slot, Tcp, Tls};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// Command line client for oxicache.
#[derive(Parser)]
#[command(version)]
struct Args {
    /// Server address, `host:port`, or the absolute path of its Unix socket;
    /// with --tls-ca the host is also the name the server's certificate must
    /// be issued for. Commands go to this one server: in a cluster it has its
    /// share of its zone's keys. What `set` and `del` change here is deleted
    /// from the other servers, if they have an invalidation log.
    #[arg(long, env = "OXICACHE_ADDR", default_value = "127.0.0.1:4433")]
    addr: String,
    /// Shared secret presented on every connection.
    #[arg(long, env = "OXICACHE_TOKEN", hide_env_values = true)]
    token: String,
    /// Connect over TLS, trusting the CA certificates in this PEM file.
    #[arg(long, value_name = "PEM")]
    tls_ca: Option<PathBuf>,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Fetch one or more keys.
    Get {
        #[arg(required = true)]
        keys: Vec<String>,
    },
    /// Store key/value pairs given as alternating arguments.
    Set {
        /// Expire the entries after this long: `500ms`, `30s`, `15m`, `2h`,
        /// `7d`; a bare number is seconds. Default: no expiry.
        #[arg(long, value_parser = parse_ttl)]
        ttl: Option<Duration>,
        /// Refresh early (XFetch): near the TTL's end a read now and then
        /// finds the key missing, more often the nearer it is, so one
        /// reader refreshes it before it expires. About how long the value
        /// takes to recompute, in `--ttl`'s units. Needs `--ttl`.
        /// Zero is none.
        #[arg(long, value_parser = parse_duration, requires = "ttl")]
        early: Option<Duration>,
        #[arg(required = true)]
        kv: Vec<String>,
    },
    /// Store key/value pairs given as alternating arguments, each only if
    /// its key is not cached, and print which were stored.
    Add {
        /// Expire the entries after this long, as for `set --ttl`.
        #[arg(long, value_parser = parse_ttl)]
        ttl: Option<Duration>,
        /// Refresh early, as for `set --early`. Needs `--ttl`.
        #[arg(long, value_parser = parse_duration, requires = "ttl")]
        early: Option<Duration>,
        #[arg(required = true)]
        kv: Vec<String>,
    },
    /// Delete one or more keys.
    Del {
        #[arg(required = true)]
        keys: Vec<String>,
    },
    /// Delete one or more keys and print the values they held.
    Getdel {
        #[arg(required = true)]
        keys: Vec<String>,
    },
    /// Give one or more keys a TTL, keeping their values (memcached's
    /// `touch`).
    Expire {
        /// The new TTL, in `set --ttl`'s units.
        #[arg(value_parser = parse_ttl)]
        ttl: Duration,
        #[arg(required = true)]
        keys: Vec<String>,
    },
    /// Take the TTL off one or more keys, keeping their values.
    Persist {
        #[arg(required = true)]
        keys: Vec<String>,
    },
    /// Print how long one or more keys have left.
    Ttl {
        #[arg(required = true)]
        keys: Vec<String>,
    },
    /// Add to the integers one or more keys hold, 0 for a missing one, and
    /// print the sums. Not for what `set` here stored: those are strings.
    Incr {
        /// What to add.
        #[arg(long, default_value_t = 1, allow_negative_numbers = true)]
        by: i64,
        /// Expire the counters this makes after this long, as for
        /// `set --ttl`. One that is there keeps the TTL it has.
        #[arg(long, value_parser = parse_ttl)]
        ttl: Option<Duration>,
        #[arg(required = true)]
        keys: Vec<String>,
    },
    /// Subtract from the integers one or more keys hold, as `incr` adds.
    Decr {
        /// What to subtract.
        #[arg(long, default_value_t = 1, allow_negative_numbers = true)]
        by: i64,
        /// Expire the counters this makes, as for `incr --ttl`.
        #[arg(long, value_parser = parse_ttl)]
        ttl: Option<Duration>,
        #[arg(required = true)]
        keys: Vec<String>,
    },
    /// Run a closed-loop load test.
    Bench(BenchOpts),
    /// Print the server's counters and gauges, read from `GET /metrics` on
    /// its HTTP listener (TLS with --tls-ca, like the TCP one).
    Stats {
        /// The server's HTTP listener, `host:port` (its `--http-addr`).
        #[arg(long, env = "OXICACHE_HTTP_ADDR")]
        http_addr: String,
        /// Print the Prometheus text as served, comments included.
        #[arg(long)]
        raw: bool,
    },
    /// Print the keys the server got the most requests for in the last
    /// minute or two, estimated from a sample, read from `GET /hotkeys` on
    /// its HTTP listener.
    Hot {
        /// The server's HTTP listener, `host:port` (its `--http-addr`).
        #[arg(long, env = "OXICACHE_HTTP_ADDR")]
        http_addr: String,
        /// Print the report as served: tab-separated columns.
        #[arg(long)]
        raw: bool,
    },
}

fn at_least_one() -> RangedU64ValueParser<usize> {
    RangedU64ValueParser::new().range(1..)
}

#[derive(clap::Args)]
struct BenchOpts {
    /// Concurrent connections.
    #[arg(long, default_value_t = 8, value_parser = at_least_one())]
    conns: usize,
    /// In-flight requests per connection.
    #[arg(long, default_value_t = 16, value_parser = at_least_one())]
    pipeline: usize,
    /// Keys per request.
    #[arg(long, default_value_t = 16, value_parser = at_least_one())]
    batch: usize,
    /// Value size in bytes.
    #[arg(long, default_value_t = 128)]
    value_size: usize,
    /// Key space size.
    #[arg(long, default_value_t = 100_000, value_parser = at_least_one())]
    keys: usize,
    /// Fraction of requests that are sets (rest are gets).
    #[arg(long, default_value_t = 0.1, value_parser = parse_ratio)]
    write_ratio: f64,
    #[arg(long, default_value_t = 10)]
    seconds: u64,
    /// Write every entry with this TTL (see `set --ttl`).
    #[arg(long, value_parser = parse_ttl)]
    ttl: Option<Duration>,
    /// And with this early refresh window (see `set --early`).
    #[arg(long, value_parser = parse_duration, requires = "ttl")]
    early: Option<Duration>,
}

/// Write `text` to stdout. A reader that has read enough (`| head`) is not
/// an error.
fn say(text: &str) -> Result<()> {
    let mut out = std::io::stdout().lock();
    let text = shown(text, &out);
    match out.write_all(text.as_bytes()).and_then(|()| out.flush()) {
        Err(e) if e.kind() != std::io::ErrorKind::BrokenPipe => Err(e.into()),
        _ => Ok(()),
    }
}

/// Write an error's line to stderr. One that cannot be written is lost, where
/// `eprintln!` would end the process, and with it the answers yet to be printed.
fn complain(e: impl Display) {
    let mut err = std::io::stderr().lock();
    let line = format!("Error: {e}\n");
    let _ = err.write_all(shown(&line, &err).as_bytes());
}

/// `text` as `out` is to be given it.
fn shown<'a>(text: &'a str, out: &impl IsTerminal) -> Cow<'a, str> {
    match out.is_terminal() {
        true => for_terminal(text),
        false => text.into(),
    }
}

/// `text` with its control characters escaped, but for line ends and tabs. What
/// is cached may come from anyone, and could otherwise rewrite the screen.
fn for_terminal(text: &str) -> Cow<'_, str> {
    let acts = |c: char| c.is_control() && !matches!(c, '\n' | '\t');
    if !text.contains(acts) {
        return text.into();
    }
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match acts(c) {
            true => out.extend(c.escape_default()),
            false => out.push(c),
        }
    }
    out.into()
}

/// One `key: answer` line per key that got one, on stdout; the others' errors
/// go to stderr, and then the command has failed. The answers are printed
/// either way: those of a `getdel` are held nowhere else any more.
fn report<K: Display, T>(
    keys: impl IntoIterator<Item = K>,
    answers: Vec<oxicache_client::Result<T>>,
    show: impl Fn(T) -> String,
) -> Result<()> {
    let (mut out, mut failed, all) = (String::new(), 0, answers.len());
    for (k, answer) in keys.into_iter().zip(answers) {
        match answer {
            Ok(v) => out.push_str(&format!("{k}: {}\n", show(v))),
            Err(e) => {
                complain(format_args!("{k}: {e}"));
                failed += 1;
            }
        }
    }
    say(&out)?;
    match failed {
        0 => Ok(()),
        _ => Err(format!("{failed} of {all} keys failed").into()),
    }
}

/// Any MessagePack value; strings without their quotes, and bytes that are
/// not UTF-8 as U+FFFD.
fn show_value(v: Option<rmpv::Value>) -> String {
    match v {
        Some(rmpv::Value::String(s)) => String::from_utf8_lossy(s.as_bytes()).into_owned(),
        Some(v) => v.to_string(),
        None => "(nil)".into(),
    }
}

/// `yes` for what was done, `no` for what was not.
fn show_flag(yes: &str, no: &str) -> impl Fn(bool) -> String {
    move |done| if done { yes } else { no }.to_string()
}

/// The key/value pairs of alternating arguments, an even number of them.
fn pairs(kv: &[String]) -> Vec<(&str, &str)> {
    let (pairs, _) = kv.as_chunks();
    pairs.iter().map(|[k, v]| (&**k, &**v)).collect()
}

/// A TTL: a [duration](parse_duration) longer than zero.
fn parse_ttl(s: &str) -> std::result::Result<Duration, String> {
    let d = parse_duration(s)?;
    if d.is_zero() {
        return Err("a TTL must be longer than zero".into());
    }
    Ok(d)
}

/// A number with an optional unit (`ms`, `s`, `m`, `h`, `d`); seconds
/// without one.
fn parse_duration(s: &str) -> std::result::Result<Duration, String> {
    let s = s.trim();
    let at = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let (num, unit) = s.split_at(at);
    let n: u64 = num
        .parse()
        .map_err(|_| format!("{s:?} is not a duration like 500ms, 30s or 15m"))?;
    let ms = match unit.trim() {
        "ms" => 1,
        "" | "s" => 1_000,
        "m" => 60_000,
        "h" => 3_600_000,
        "d" => 86_400_000,
        u => return Err(format!("unknown unit {u:?}: use ms, s, m, h or d")),
    };
    let ms = n.checked_mul(ms).ok_or("duration out of range")?;
    Ok(Duration::from_millis(ms))
}

/// A fraction, from 0 to 1: a percentage would otherwise be all writes.
fn parse_ratio(s: &str) -> std::result::Result<f64, String> {
    match s.parse() {
        Ok(r) if (0.0..=1.0).contains(&r) => Ok(r),
        _ => Err("not a fraction from 0 to 1".into()),
    }
}

/// Runs `one` for a single item, or puts every one in a batch with `add`:
/// one round trip either way. An error of a single item, or of the batch as
/// a whole, is the command's; items of a batch can fail one by one.
async fn each<I, T: Reply>(
    client: &Cluster,
    items: &[I],
    one: impl AsyncFnOnce(&I) -> oxicache_client::Result<T>,
    add: impl Fn(&mut Batch, &I) -> oxicache_client::Result<Slot<T>>,
) -> oxicache_client::Result<Vec<oxicache_client::Result<T>>> {
    if let [item] = items {
        return Ok(vec![Ok(one(item).await?)]);
    }
    let mut b = Batch::new();
    let slots = items
        .iter()
        .map(|i| add(&mut b, i))
        .collect::<oxicache_client::Result<Vec<_>>>()?;
    let out = client.batch(b).await?;
    Ok(slots.into_iter().map(|s| out.get(s)).collect())
}

/// Runs a command on `keys`, as [`each`] does, and prints what `show` makes of
/// each one's answer.
async fn on_keys<T: Reply>(
    client: &Cluster,
    keys: &[String],
    one: impl AsyncFnOnce(&String) -> oxicache_client::Result<T>,
    add: impl Fn(&mut Batch, &String) -> Slot<T>,
    show: impl Fn(T) -> String,
) -> Result<()> {
    let answers = each(client, keys, one, |b, k| Ok(add(b, k))).await?;
    report(keys, answers, show)
}

#[tokio::main]
async fn main() -> ExitCode {
    // Not returned from here, which would print it as `Debug` does.
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            complain(e);
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<()> {
    oxicache_wire::io::tune_allocator();
    let args = Args::parse();
    let token = args.token.as_bytes();
    if let Cmd::Stats { http_addr, raw } = &args.cmd {
        let text = fetch("/metrics", http_addr, args.tls_ca.as_deref(), token).await?;
        return say(&if *raw { text } else { format_metrics(&text) });
    }
    if let Cmd::Hot { http_addr, raw } = &args.cmd {
        let text = fetch("/hotkeys", http_addr, args.tls_ca.as_deref(), token).await?;
        return say(&if *raw { text } else { format_hot(&text) });
    }
    let socket = args.addr.starts_with('/');
    let (host, _) = args
        .addr
        .rsplit_once(':')
        .or(socket.then_some(("", "")))
        .ok_or("--addr must be host:port or the path of a unix socket")?;
    if socket && args.tls_ca.is_some() {
        return Err("--tls-ca: a unix socket is served without TLS".into());
    }
    if let Cmd::Set { kv, .. } | Cmd::Add { kv, .. } = &args.cmd
        && kv.len() % 2 != 0
    {
        return Err("set and add expect key value pairs".into());
    }
    // `localhost` may resolve to ::1 before 127.0.0.1; the first address
    // that accepts is the server's, for every connection from here on.
    let addrs: Vec<String> = if socket {
        vec![args.addr.clone()]
    } else {
        let found = tokio::net::lookup_host(&args.addr).await;
        let found = found.map_err(|e| format!("{}: {e}", args.addr))?;
        found.map(|a| a.to_string()).collect()
    };
    if addrs.is_empty() {
        return Err(format!("{}: no address", args.addr).into());
    }
    let tls = tls_for(host, args.tls_ca.as_deref())?;
    let connected = connect_any(&addrs, tls.as_ref(), token).await;
    let (addr, client) = connected.map_err(|e| format!("{}: {e}", args.addr))?;
    match args.cmd {
        Cmd::Get { keys } => {
            on_keys(
                &client,
                &keys,
                async |k| client.get(k).await,
                |b, k| b.get(k),
                show_value,
            )
            .await?;
        }
        Cmd::Getdel { keys } => {
            on_keys(
                &client,
                &keys,
                async |k| client.getdel(k).await,
                |b, k| b.getdel(k),
                show_value,
            )
            .await?;
        }
        Cmd::Set { ttl, early, kv } => {
            // Values are stored as MessagePack strings.
            let pairs = pairs(&kv);
            // A window of zero (none given) is sent as a plain SETEX.
            let early = early.unwrap_or_default();
            let set = each(
                &client,
                &pairs,
                async |&(k, v)| match ttl {
                    Some(ttl) => client.set(k, v).ex(ttl).early(early).await,
                    None => client.set(k, v).await,
                },
                |b, &(k, v)| match ttl {
                    Some(ttl) => b.set_ex_early(k, v, ttl, early),
                    None => b.set(k, v),
                },
            )
            .await?;
            let stored = set.iter().filter(|r| r.is_ok()).count();
            if stored > 0 {
                say(&format!("OK ({stored} entries)\n"))?;
            }
            let failed = pairs.iter().zip(set).filter(|(_, r)| r.is_err());
            let (keys, errors): (Vec<_>, Vec<_>) = failed.map(|(&(k, _), r)| (k, r)).unzip();
            report(keys, errors, |()| String::new())?;
        }
        Cmd::Add { ttl, early, kv } => {
            // Values are stored as MessagePack strings, as for `set`.
            let pairs = pairs(&kv);
            let early = early.unwrap_or_default();
            let stored = each(
                &client,
                &pairs,
                async |&(k, v)| {
                    let add = client.set(k, v).if_absent();
                    match ttl {
                        Some(ttl) => add.ex(ttl).early(early).await,
                        None => add.await,
                    }
                },
                |b, &(k, v)| match ttl {
                    Some(ttl) => b.add_ex_early(k, v, ttl, early),
                    None => b.add(k, v),
                },
            )
            .await?;
            let keys = pairs.iter().map(|(k, _)| k);
            report(keys, stored, show_flag("stored", "exists"))?;
        }
        Cmd::Del { keys } => {
            on_keys(
                &client,
                &keys,
                async |k| client.del(k).await,
                |b, k| b.del(k),
                show_flag("deleted", "(nil)"),
            )
            .await?;
        }
        Cmd::Expire { ttl, keys } => {
            on_keys(
                &client,
                &keys,
                async |k| client.expire(k, ttl).await,
                |b, k| b.expire(k, ttl),
                show_flag("updated", "(nil)"),
            )
            .await?;
        }
        Cmd::Persist { keys } => {
            on_keys(
                &client,
                &keys,
                async |k| client.persist(k).await,
                |b, k| b.persist(k),
                show_flag("persisted", "(nil)"),
            )
            .await?;
        }
        Cmd::Ttl { keys } => {
            on_keys(
                &client,
                &keys,
                async |k| client.ttl(k).await,
                |b, k| b.ttl(k),
                |l| match l {
                    Some(Expiry::In(d)) => format!("{}ms", d.as_millis()),
                    Some(Expiry::Never) => "no expiry".into(),
                    None => "(nil)".into(),
                },
            )
            .await?;
        }
        Cmd::Incr { by, ttl, keys } => {
            on_keys(
                &client,
                &keys,
                async |k| match ttl {
                    Some(ttl) => client.incr(k, by).ex(ttl).await,
                    None => client.incr(k, by).await,
                },
                |b, k| match ttl {
                    Some(ttl) => b.incr_ex(k, by, ttl),
                    None => b.incr(k, by),
                },
                |n| n.to_string(),
            )
            .await?;
        }
        Cmd::Decr { by, ttl, keys } => {
            on_keys(
                &client,
                &keys,
                async |k| match ttl {
                    Some(ttl) => client.decr(k, by).ex(ttl).await,
                    None => client.decr(k, by).await,
                },
                |b, k| match ttl {
                    Some(ttl) => b.decr_ex(k, by, ttl),
                    None => b.decr(k, by),
                },
                |n| n.to_string(),
            )
            .await?;
        }
        Cmd::Bench(opts) => {
            drop(client);
            bench(addr, tls, token, opts).await?;
        }
        Cmd::Stats { .. } | Cmd::Hot { .. } => unreachable!("answered before connecting"),
    }
    Ok(())
}

/// TLS for a server at `host` (from a `host:port`) when `ca` is given.
fn tls_for(host: &str, ca: Option<&std::path::Path>) -> Result<Option<Tls>> {
    let Some(ca) = ca else { return Ok(None) };
    let name = ServerName::try_from(host.trim_matches(['[', ']']).to_string())?;
    Ok(Some(Tls::trusting(ca)?.server_name(name)))
}

/// Largest report read; the real ones are a few KiB.
const MAX_REPORT: usize = 1 << 20;

/// How long a report may take: a server that accepts and says nothing would
/// otherwise be waited for without end.
const REPORT_TIMEOUT: Duration = Duration::from_secs(5);

/// `GET path` (`/metrics`, `/hotkeys`) from the HTTP listener at `addr`, its
/// body as text.
async fn fetch(
    path: &str,
    addr: &str,
    ca: Option<&std::path::Path>,
    token: &[u8],
) -> Result<String> {
    tokio::time::timeout(REPORT_TIMEOUT, report_at(path, addr, ca, token))
        .await
        .map_err(|_| format!("{addr}: no answer in {REPORT_TIMEOUT:?}"))?
}

async fn report_at(
    path: &str,
    addr: &str,
    ca: Option<&std::path::Path>,
    token: &[u8],
) -> Result<String> {
    let (host, _) = addr
        .rsplit_once(':')
        .ok_or("--http-addr must be host:port")?;
    let tls = tls_for(host, ca)?;
    // Tries every address the name has: the first that accepts is the server's.
    let tcp = tokio::net::TcpStream::connect(addr)
        .await
        .map_err(|e| format!("{addr}: {e}"))?;
    let mut req =
        format!("GET {path} HTTP/1.1\r\nhost: {addr}\r\nauthorization: Bearer ").into_bytes();
    req.extend_from_slice(token);
    req.extend_from_slice(b"\r\nconnection: close\r\n\r\n");
    let (status, body) = match tls {
        Some(tls) => {
            let conn = tokio_rustls::TlsConnector::from(tls.config)
                .connect(tls.server_name.expect("set by tls_for"), tcp)
                .await?;
            http_get(conn, &req).await
        }
        None => http_get(tcp, &req).await,
    }
    .map_err(|e| format!("{path}: {e}"))?;
    let body = String::from_utf8(body).map_err(|_| format!("{path}: the body is not UTF-8"))?;
    match status {
        200 => Ok(body),
        // Every error the server sends carries its reason as the body.
        _ => Err(format!("{path}: HTTP {status}: {}", body.trim()).into()),
    }
}

/// Read some more of a response that is not all there yet.
async fn read_more(s: &mut (impl AsyncRead + Unpin), buf: &mut Vec<u8>) -> Result<()> {
    if buf.len() > MAX_REPORT {
        return Err("response too large".into());
    }
    if s.read_buf(buf).await? == 0 {
        return Err("the server closed the connection mid-response".into());
    }
    Ok(())
}

/// Send `req` and read one response: its status and `content-length` body
/// (the server frames every response that way).
async fn http_get<S: AsyncRead + AsyncWrite + Unpin>(
    mut s: S,
    req: &[u8],
) -> Result<(u16, Vec<u8>)> {
    s.write_all(req).await?;
    s.flush().await?;
    let mut buf = Vec::with_capacity(4 << 10);
    let head_end = loop {
        read_more(&mut s, &mut buf).await?;
        if let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break end;
        }
    };
    let head = std::str::from_utf8(&buf[..head_end]).map_err(|_| "bad response")?;
    let len: usize = head
        .lines()
        .skip(1)
        .find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.trim()
                .eq_ignore_ascii_case("content-length")
                .then(|| v.trim())
        })
        .and_then(|v| v.parse().ok())
        .ok_or("response without a content-length")?;
    let start = head_end + 4;
    while buf.len() < start + len {
        read_more(&mut s, &mut buf).await?;
    }
    let status = std::str::from_utf8(&buf[..start])
        .ok()
        .and_then(|h| h.split(' ').nth(1)?.parse().ok())
        .ok_or("bad status line")?;
    buf.truncate(start + len);
    buf.drain(..start);
    Ok((status, buf))
}

/// The `/hotkeys` report with its columns lined up; the server's first line,
/// which says what was sampled, without the `#`.
fn format_hot(text: &str) -> String {
    let mut out = String::new();
    let mut rows = Vec::new();
    for l in text.lines() {
        // The key is last: it is escaped, so it holds no tab.
        let cols: Vec<&str> = l.split('\t').collect();
        match (cols[..].try_into(), l.strip_prefix("# ")) {
            (_, Some(head)) if cols.len() == 1 => out.push_str(&format!("{head}\n")),
            (Ok::<[&str; 5], _>(row), None) => rows.push(row),
            _ => {}
        }
    }
    if rows.is_empty() {
        out.push_str("no key stands out\n");
        return out;
    }
    out.push_str(&format!(
        "{:>7}  {:>10}  {:>8}  key\n",
        "share", "req/s", "samples"
    ));
    for [share, rate, samples, _, key] in rows {
        out.push_str(&format!("{share:>6}%  {rate:>10}  {samples:>8}  {key}\n"));
    }
    out
}

/// One `name value` line per sample, without the `oxicache_` prefix,
/// values aligned; byte gauges also in a readable unit.
fn format_metrics(text: &str) -> String {
    let samples: Vec<(&str, &str)> = text
        .lines()
        .filter(|l| !l.starts_with('#'))
        .filter_map(|l| l.rsplit_once(' '))
        .map(|(n, v)| (n.trim_prefix("oxicache_"), v))
        .collect();
    let width = samples.iter().map(|(n, _)| n.len()).max().unwrap_or(0);
    let mut out = String::new();
    for (name, value) in samples {
        let human = match value.parse::<u64>() {
            Ok(b)
                if (name.ends_with("_bytes") || name.ends_with("_bytes_total")) && b >= 1 << 10 =>
            {
                format!(" ({})", bytes(b))
            }
            _ => String::new(),
        };
        out.push_str(&format!("{name:<width$}  {value}{human}\n"));
    }
    out
}

fn bytes(b: u64) -> String {
    let (div, unit) = match b {
        _ if b >= 1 << 30 => (1u64 << 30, "GiB"),
        _ if b >= 1 << 20 => (1 << 20, "MiB"),
        _ => (1 << 10, "KiB"),
    };
    format!("{:.1} {unit}", b as f64 / div as f64)
}

/// A connection to the server at `addr`: a cluster of one.
async fn connect(addr: &str, tls: Option<&Tls>, token: &[u8]) -> oxicache_client::Result<Cluster> {
    let mut tcp = Tcp::new(token);
    if let Some(tls) = tls {
        tcp = tcp.tls(tls.clone());
    }
    let builder = Cluster::builder([addr], move |_, _| tcp.clone());
    builder.connect().await
}

/// [`connect`] to the first of `addrs` (at least one) that answers, and which
/// it was.
async fn connect_any<'a>(
    addrs: &'a [String],
    tls: Option<&Tls>,
    token: &[u8],
) -> oxicache_client::Result<(&'a str, Cluster)> {
    let mut last = None;
    for addr in addrs {
        match connect(addr, tls, token).await {
            Ok(client) => return Ok((addr, client)),
            // Only an address nobody answered on is worth skipping: a
            // server that answered (a refused token, say) is the server.
            Err(e @ (oxicache_client::Error::Io(_) | oxicache_client::Error::Closed)) => {
                last = Some(e);
            }
            Err(e) => return Err(e),
        }
    }
    Err(last.expect("at least one address"))
}

/// The bench's `keyspace` keys, `bench:` and a zero-padded index, laid
/// end to end, and the length every one of them has: the index is padded
/// to the widest one's digits (at least 8), so that the stride holds for
/// every key however large the key space.
fn bench_keys(keyspace: usize) -> (usize, Arc<[u8]>) {
    let width = key_width(keyspace);
    let keys = (0..keyspace)
        .flat_map(|i| format!("bench:{i:0width$}").into_bytes())
        .collect();
    ("bench:".len() + width, keys)
}

/// Digits of the largest index of `keyspace` keys, at least 8.
fn key_width(keyspace: usize) -> usize {
    keyspace.saturating_sub(1).to_string().len().max(8)
}

async fn bench(addr: &str, tls: Option<Tls>, token: &[u8], opts: BenchOpts) -> Result<()> {
    let BenchOpts {
        conns,
        pipeline,
        batch,
        value_size,
        keys: keyspace,
        write_ratio,
        seconds,
        ttl,
        early,
    } = opts;
    // A window of zero (none given) is sent as a plain SETEX.
    let early = early.unwrap_or_default();
    let value = "x".repeat(value_size);
    // One contiguous buffer with a fixed stride: picking a key is index
    // arithmetic, not a pointer chase into a separate allocation per key.
    let (key_len, keys) = bench_keys(keyspace);

    let mut clients = Vec::with_capacity(conns);
    for _ in 0..conns {
        clients.push(connect(addr, tls.as_ref(), token).await?);
    }
    let start = Instant::now();
    // Set once, at the end: the loops read a line nobody writes until then,
    // instead of each reading the clock per request.
    let stop = Arc::new(AtomicBool::new(false));
    tokio::spawn({
        let stop = stop.clone();
        async move {
            // Not `start` plus it: that overflows for a run without an end.
            tokio::time::sleep(Duration::from_secs(seconds)).await;
            stop.store(true, Relaxed);
        }
    });

    let mut tasks = Vec::new();
    for (c, client) in clients.into_iter().enumerate() {
        for p in 0..pipeline {
            let (client, stop, value, keys) =
                (client.clone(), stop.clone(), value.clone(), keys.clone());
            tasks.push(tokio::spawn(async move {
                let mut rng = (c * 1_000_003 + p * 7919 + 1) as u64;
                let mut next = move || {
                    rng ^= rng << 13;
                    rng ^= rng >> 7;
                    rng ^= rng << 17;
                    rng
                };
                // Reused across iterations: the bench client caps the whole
                // loopback run, so per-request allocations cost throughput.
                // Batch buffers fit headers, keys and values with room to spare.
                let write_bytes = batch * (key_len + value_size + 24);
                let read_bytes = batch * (key_len + 8);
                let mut ks: Vec<&[u8]> = Vec::with_capacity(batch);
                let mut slots = Vec::with_capacity(batch);
                let mut stored = Vec::with_capacity(batch);
                // Tallied per task and summed at the end: counters shared
                // by every task would be lines the bench threads take turns
                // writing, on every request. `gets` counts keys read: the
                // hit ratio is of these, not of every op.
                let (mut ops, mut reqs, mut hits, mut gets) = (0u64, 0u64, 0u64, 0u64);
                while !stop.load(Relaxed) {
                    ks.clear();
                    for _ in 0..batch {
                        let i = next() as usize % keyspace * key_len;
                        ks.push(&keys[i..i + key_len]);
                    }
                    let write = (next() % 10_000) as f64 / 10_000.0 < write_ratio;
                    // Skip over each value without building it: the bench
                    // measures the cache, not deserialisation.
                    type Skip = serde::de::IgnoredAny;
                    if let [k] = ks.as_slice() {
                        if write {
                            match ttl {
                                Some(ttl) => {
                                    client.set(k, value.as_str()).ex(ttl).early(early).await?
                                }
                                None => client.set(k, value.as_str()).await?,
                            }
                        } else if client.get::<Skip>(k).await?.is_some() {
                            hits += 1;
                        }
                    } else {
                        let mut b =
                            Batch::with_capacity(if write { write_bytes } else { read_bytes });
                        if write {
                            stored.clear();
                            for k in &ks {
                                stored.push(match ttl {
                                    Some(ttl) => b.set_ex_early(k, value.as_str(), ttl, early)?,
                                    None => b.set(k, value.as_str())?,
                                });
                            }
                            let out = client.batch(b).await?;
                            // A refused item is an error, as it is alone, and
                            // not a request to count.
                            for &s in &stored {
                                out.get(s)?;
                            }
                        } else {
                            slots.clear();
                            for k in &ks {
                                slots.push(b.get::<Skip>(k));
                            }
                            let out = client.batch(b).await?;
                            for &s in &slots {
                                if out.get(s)?.is_some() {
                                    hits += 1;
                                }
                            }
                        }
                    }
                    if !write {
                        gets += batch as u64;
                    }
                    ops += batch as u64;
                    reqs += 1;
                }
                Ok::<_, oxicache_client::Error>((ops, reqs, hits, gets))
            }));
        }
    }
    let (mut ops, mut reqs, mut hits, mut gets) = (0, 0, 0, 0);
    for t in tasks {
        let (o, r, h, g) = t.await??;
        (ops, reqs, hits, gets) = (ops + o, reqs + r, hits + h, gets + g);
    }
    let secs = start.elapsed().as_secs_f64();
    say(&format!(
        "{conns} conns x {pipeline} pipeline, batch {batch}: {:.0} req/s, {:.0} ops/s, hit ratio {:.1}%\n",
        reqs as f64 / secs,
        ops as f64 / secs,
        100.0 * hits as f64 / gets.max(1) as f64
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_terminal_is_shown_control_characters_and_not_told_them() {
        let (line, title) = ("a\tb é\n", "\u{1b}]0;x\u{7}\r\u{9b}2J");
        assert_eq!(for_terminal(line), line);
        assert_eq!(for_terminal(title), r"\u{1b}]0;x\u{7}\r\u{9b}2J");
    }

    /// Every key is `key_len` long, so the stride finds each one whole.
    #[test]
    fn bench_keys_have_one_stride() {
        let (key_len, keys) = bench_keys(1000);
        assert_eq!(key_len, "bench:00000000".len());
        assert_eq!(keys.len(), 1000 * key_len);
        assert_eq!(&keys[999 * key_len..], b"bench:00000999");
    }

    /// Past 10^8 keys the indices need a ninth digit, and every key gets
    /// it: key 100 000 000 is not cut down to key 10 000 000.
    #[test]
    fn key_width_grows_with_the_key_space() {
        assert_eq!(key_width(1), 8);
        assert_eq!(key_width(100_000_000), 8);
        assert_eq!(key_width(100_000_001), 9);
        assert_eq!(key_width(usize::MAX), usize::MAX.to_string().len());
        let width = key_width(100_000_001);
        assert_eq!(format!("bench:{:0width$}", 7), "bench:000000007");
    }
}
