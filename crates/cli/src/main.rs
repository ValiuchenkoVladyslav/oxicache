//! `oxicache-cli`: get, set, add, del, getdel, expire, persist, ttl and a load
//! test against an oxicache server,
//! built on the `oxicache-client` library, and its stats from the HTTP
//! listener's `/metrics`.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::{Duration, Instant};

use clap::{Parser, Subcommand};
use oxicache_client::{Batch, Client, Expiry, Reply, ServerName, Slot, Tls};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// Command line client for oxicache.
#[derive(Parser)]
#[command(version)]
struct Args {
    /// Server address, `host:port`; with --tls-ca the host is also the name
    /// the server's certificate must be issued for.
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
        #[arg(long, value_parser = parse_window, requires = "ttl")]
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
        #[arg(long, value_parser = parse_window, requires = "ttl")]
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

#[derive(clap::Args)]
struct BenchOpts {
    /// Concurrent connections.
    #[arg(long, default_value_t = 8,
          value_parser = clap::builder::RangedU64ValueParser::<usize>::new().range(1..))]
    conns: usize,
    /// In-flight requests per connection.
    #[arg(long, default_value_t = 16,
          value_parser = clap::builder::RangedU64ValueParser::<usize>::new().range(1..))]
    pipeline: usize,
    /// Keys per request.
    #[arg(long, default_value_t = 16,
          value_parser = clap::builder::RangedU64ValueParser::<usize>::new().range(1..))]
    batch: usize,
    /// Value size in bytes.
    #[arg(long, default_value_t = 128)]
    value_size: usize,
    /// Key space size.
    #[arg(long, default_value_t = 100_000,
          value_parser = clap::builder::RangedU64ValueParser::<usize>::new().range(1..))]
    keys: usize,
    /// Fraction of requests that are sets (rest are gets).
    #[arg(long, default_value_t = 0.1)]
    write_ratio: f64,
    #[arg(long, default_value_t = 10)]
    seconds: u64,
    /// Write every entry with this TTL (see `set --ttl`).
    #[arg(long, value_parser = parse_ttl)]
    ttl: Option<Duration>,
    /// And with this early refresh window (see `set --early`).
    #[arg(long, value_parser = parse_window, requires = "ttl")]
    early: Option<Duration>,
}

/// One `key: value` line per key. Any MessagePack value prints; strings
/// without their quotes, and bytes that are not UTF-8 as U+FFFD.
fn print_values(keys: &[String], vals: Vec<Option<rmpv::Value>>) {
    for (k, v) in keys.iter().zip(vals) {
        match v {
            Some(rmpv::Value::String(s)) => {
                println!("{k}: {}", String::from_utf8_lossy(s.as_bytes()))
            }
            Some(v) => println!("{k}: {v}"),
            None => println!("{k}: (nil)"),
        }
    }
}

/// A TTL: a [duration](parse_duration) longer than zero.
fn parse_ttl(s: &str) -> std::result::Result<Duration, String> {
    let d = parse_duration(s)?;
    if d.is_zero() {
        return Err("a TTL must be longer than zero".into());
    }
    Ok(d)
}

/// An early refresh window: a [duration](parse_duration), zero for none.
fn parse_window(s: &str) -> std::result::Result<Duration, String> {
    parse_duration(s)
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

/// Runs `one` for a single key, or puts every key in one batch with `add`:
/// one round trip either way.
async fn per_key<T: Reply>(
    client: &Client,
    keys: &[String],
    one: impl AsyncFnOnce(&str) -> oxicache_client::Result<T>,
    add: impl Fn(&mut Batch, &str) -> Slot<T>,
) -> oxicache_client::Result<Vec<T>> {
    if let [key] = keys {
        return Ok(vec![one(key).await?]);
    }
    let mut b = Batch::new();
    let slots: Vec<_> = keys.iter().map(|k| add(&mut b, k)).collect();
    let out = client.batch(b).await?;
    slots.into_iter().map(|s| out.get(s)).collect()
}

#[tokio::main]
async fn main() -> Result<()> {
    oxicache_wire::io::tune_allocator();
    let args = Args::parse();
    let token = args.token.as_bytes();
    if let Cmd::Stats { http_addr, raw } = &args.cmd {
        let text = fetch("/metrics", http_addr, args.tls_ca.as_deref(), token).await?;
        print!("{}", if *raw { text } else { format_metrics(&text) });
        return Ok(());
    }
    if let Cmd::Hot { http_addr, raw } = &args.cmd {
        let text = fetch("/hotkeys", http_addr, args.tls_ca.as_deref(), token).await?;
        print!("{}", if *raw { text } else { format_hot(&text) });
        return Ok(());
    }
    let (host, _) = args
        .addr
        .rsplit_once(':')
        .ok_or("--addr must be host:port")?;
    if let Cmd::Set { kv, .. } | Cmd::Add { kv, .. } = &args.cmd
        && kv.len() % 2 != 0
    {
        return Err("set and add expect key value pairs".into());
    }
    // `localhost` may resolve to ::1 before 127.0.0.1; the first address
    // that accepts is the server's, for every connection from here on.
    let addrs: Vec<SocketAddr> = tokio::net::lookup_host(&args.addr).await?.collect();
    if addrs.is_empty() {
        return Err(format!("{}: no address", args.addr).into());
    }
    let tls = tls_for(host, args.tls_ca.as_deref())?;
    let mut last = None;
    let mut connected = None;
    for &a in &addrs {
        match connect(a, tls.as_ref(), token).await {
            Ok(c) => {
                connected = Some((a, c));
                break;
            }
            // Only an address nobody answered on is worth skipping: a
            // server that answered (a refused token, say) is the server.
            Err(e @ (oxicache_client::Error::Io(_) | oxicache_client::Error::Closed)) => {
                last = Some(e);
            }
            Err(e) => return Err(e.into()),
        }
    }
    let Some((addr, client)) = connected else {
        return Err(last.expect("at least one address").into());
    };
    match args.cmd {
        Cmd::Get { keys } => {
            let vals: Vec<Option<rmpv::Value>> = if let [key] = keys.as_slice() {
                vec![client.get(key).await?]
            } else {
                let mut b = Batch::new();
                let slots: Vec<_> = keys.iter().map(|k| b.get::<rmpv::Value>(k)).collect();
                let out = client.batch(b).await?;
                slots
                    .into_iter()
                    .map(|s| out.get(s))
                    .collect::<oxicache_client::Result<_>>()?
            };
            print_values(&keys, vals);
        }
        Cmd::Getdel { keys } => {
            let vals: Vec<Option<rmpv::Value>> = if let [key] = keys.as_slice() {
                vec![client.getdel(key).await?]
            } else {
                let mut b = Batch::new();
                let slots: Vec<_> = keys.iter().map(|k| b.getdel::<rmpv::Value>(k)).collect();
                let out = client.batch(b).await?;
                slots
                    .into_iter()
                    .map(|s| out.get(s))
                    .collect::<oxicache_client::Result<_>>()?
            };
            print_values(&keys, vals);
        }
        Cmd::Set { ttl, early, kv } => {
            // Values are stored as MessagePack strings.
            let pairs: Vec<(&str, &str)> = kv
                .chunks(2)
                .map(|c| (c[0].as_str(), c[1].as_str()))
                .collect();
            if let [(k, v)] = pairs.as_slice() {
                // A window of zero (none given) is sent as a plain SETEX.
                match ttl {
                    Some(ttl) => {
                        client
                            .set(k, v)
                            .ex(ttl)
                            .early(early.unwrap_or_default())
                            .await?
                    }
                    None => client.set(k, v).await?,
                }
            } else {
                let mut b = Batch::new();
                let slots = pairs
                    .iter()
                    .map(|(k, v)| match ttl {
                        Some(ttl) => b.set(k, v).ex(ttl).early(early.unwrap_or_default()).push(),
                        None => b.set(k, v).push(),
                    })
                    .collect::<oxicache_client::Result<Vec<_>>>()?;
                let out = client.batch(b).await?;
                for s in slots {
                    out.get(s)?;
                }
            }
            println!("OK ({} entries)", pairs.len());
        }
        Cmd::Add { ttl, early, kv } => {
            // Values are stored as MessagePack strings, as for `set`.
            let pairs: Vec<(&str, &str)> = kv
                .chunks(2)
                .map(|c| (c[0].as_str(), c[1].as_str()))
                .collect();
            let stored: Vec<bool> = if let [(k, v)] = pairs.as_slice() {
                vec![match ttl {
                    Some(ttl) => {
                        client
                            .set(k, v)
                            .ex(ttl)
                            .early(early.unwrap_or_default())
                            .if_absent()
                            .await?
                    }
                    None => client.set(k, v).if_absent().await?,
                }]
            } else {
                let mut b = Batch::new();
                let slots = pairs
                    .iter()
                    .map(|(k, v)| match ttl {
                        Some(ttl) => b
                            .set(k, v)
                            .ex(ttl)
                            .early(early.unwrap_or_default())
                            .if_absent()
                            .push(),
                        None => b.set(k, v).if_absent().push(),
                    })
                    .collect::<oxicache_client::Result<Vec<_>>>()?;
                let out = client.batch(b).await?;
                slots
                    .into_iter()
                    .map(|s| out.get(s))
                    .collect::<oxicache_client::Result<_>>()?
            };
            for ((k, _), s) in pairs.iter().zip(stored) {
                println!("{k}: {}", if s { "stored" } else { "exists" });
            }
        }
        Cmd::Del { keys } => {
            let flags = per_key(
                &client,
                &keys,
                async |k| client.del(k).await,
                |b, k| b.del(k),
            )
            .await?;
            for (k, f) in keys.iter().zip(flags) {
                println!("{k}: {}", if f { "deleted" } else { "(nil)" });
            }
        }
        Cmd::Expire { ttl, keys } => {
            let flags = per_key(
                &client,
                &keys,
                async |k| client.expire(k, ttl).await,
                |b, k| b.expire(k, ttl),
            )
            .await?;
            for (k, f) in keys.iter().zip(flags) {
                println!("{k}: {}", if f { "updated" } else { "(nil)" });
            }
        }
        Cmd::Persist { keys } => {
            let flags = per_key(
                &client,
                &keys,
                async |k| client.persist(k).await,
                |b, k| b.persist(k),
            )
            .await?;
            for (k, f) in keys.iter().zip(flags) {
                println!("{k}: {}", if f { "persisted" } else { "(nil)" });
            }
        }
        Cmd::Ttl { keys } => {
            let left = per_key(
                &client,
                &keys,
                async |k| client.ttl(k).await,
                |b, k| b.ttl(k),
            )
            .await?;
            for (k, l) in keys.iter().zip(left) {
                match l {
                    Some(Expiry::In(d)) => println!("{k}: {}ms", d.as_millis()),
                    Some(Expiry::Never) => println!("{k}: no expiry"),
                    None => println!("{k}: (nil)"),
                }
            }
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
    Ok(Some(Tls::trusting(ca, name)?))
}

/// Largest report read; the real ones are a few KiB.
const MAX_REPORT: usize = 1 << 20;

/// `GET path` (`/metrics`, `/hotkeys`) from the HTTP listener at `addr`, its
/// body as text.
async fn fetch(
    path: &str,
    addr: &str,
    ca: Option<&std::path::Path>,
    token: &[u8],
) -> Result<String> {
    let (host, _) = addr
        .rsplit_once(':')
        .ok_or("--http-addr must be host:port")?;
    let tls = tls_for(host, ca)?;
    // As for TCP: the first address that accepts is the server's.
    let mut last = None;
    let mut tcp = None;
    for a in tokio::net::lookup_host(addr).await? {
        match tokio::net::TcpStream::connect(a).await {
            Ok(s) => {
                tcp = Some(s);
                break;
            }
            Err(e) => last = Some(e),
        }
    }
    let tcp = match (tcp, last) {
        (Some(s), _) => s,
        (None, Some(e)) => return Err(format!("{addr}: {e}").into()),
        (None, None) => return Err(format!("{addr}: no address").into()),
    };
    let mut req =
        format!("GET {path} HTTP/1.1\r\nhost: {addr}\r\nauthorization: Bearer ").into_bytes();
    req.extend_from_slice(token);
    req.extend_from_slice(b"\r\nconnection: close\r\n\r\n");
    let (status, body) = match tls {
        Some(tls) => {
            let conn = tokio_rustls::TlsConnector::from(tls.config)
                .connect(tls.server_name, tcp)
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

/// Send `req` and read one response: its status and `content-length` body
/// (the server frames every response that way).
async fn http_get<S: AsyncRead + AsyncWrite + Unpin>(
    mut s: S,
    req: &[u8],
) -> Result<(u16, Vec<u8>)> {
    s.write_all(req).await?;
    s.flush().await?;
    let mut buf = Vec::with_capacity(4 << 10);
    let mut want: Option<(usize, usize)> = None; // (body start, body length)
    loop {
        if let Some((start, len)) = want
            && buf.len() >= start + len
        {
            break;
        }
        if buf.len() > MAX_REPORT {
            return Err("response too large".into());
        }
        if s.read_buf(&mut buf).await? == 0 {
            return Err("the server closed the connection mid-response".into());
        }
        if want.is_none()
            && let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n")
        {
            let head = std::str::from_utf8(&buf[..end]).map_err(|_| "bad response")?;
            let len = head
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
            want = Some((end + 4, len));
        }
    }
    let (start, len) = want.expect("set before the loop ends");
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
        .map(|(n, v)| (n.strip_prefix("oxicache_").unwrap_or(n), v))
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

async fn connect(
    addr: SocketAddr,
    tls: Option<&Tls>,
    token: &[u8],
) -> oxicache_client::Result<Client> {
    match tls {
        Some(tls) => Client::connect_tls(addr, tls.clone(), token).await,
        None => Client::connect(addr, token).await,
    }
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

async fn bench(addr: SocketAddr, tls: Option<Tls>, token: &[u8], opts: BenchOpts) -> Result<()> {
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
            tokio::time::sleep_until((start + Duration::from_secs(seconds)).into()).await;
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
                            for k in &ks {
                                match ttl {
                                    Some(ttl) => {
                                        b.set(k, value.as_str()).ex(ttl).early(early).push()?
                                    }
                                    None => b.set(k, value.as_str()).push()?,
                                };
                            }
                            client.batch(b).await?;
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
    println!(
        "{conns} conns x {pipeline} pipeline, batch {batch}: {:.0} req/s, {:.0} ops/s, hit ratio {:.1}%",
        reqs as f64 / secs,
        ops as f64 / secs,
        100.0 * hits as f64 / gets.max(1) as f64
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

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
