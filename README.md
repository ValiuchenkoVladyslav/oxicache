# oxicache — high performance cache for distributed systems

An in-memory cache server in Rust, with clients for Rust and TypeScript.

- **High hit ratio.** Adaptive eviction (CAR) that beats LRU and memcached on
  [most workloads](bench/hitratio/README.md).
- **Bounded memory.** The capacity limits the whole process, not just the values.
- **No stampedes.** Leases let one client recompute a missing key while the rest wait; early
  refresh renews a hot key before it expires.
- **TTLs, locks and batches.** Millisecond TTLs, add-if-missing, get-and-delete, and any mix of
  operations in one round trip.
- **Counters.** Atomic increments and decrements of any integer value, at no extra memory.
- **Rate limits.** GCRA token buckets, several in one atomic step, at the cost of a small entry each.
- **TCP and HTTP.** HTTP is for edge runtimes and lambdas that only have `fetch`.
- **Clusters.** Consistent hashing in the client, with failover and DNS discovery.
- **Ready to operate.** Token auth, TLS 1.3, Prometheus metrics, a hot-key report, and restarts
  that keep the cache.

## Quick start

The server needs Linux with io_uring.

```sh
OXICACHE_TOKEN=s3cret cargo run --release -p oxicache-server -- --capacity 1G
```

Try it with the CLI:

```sh
export OXICACHE_TOKEN=s3cret
cargo run --release -p oxicache-cli -- set --ttl 30s greeting hello
cargo run --release -p oxicache-cli -- get greeting
cargo run --release -p oxicache-cli -- --help
```

## Settings

Each setting is a flag or an environment variable; the flag wins.

| flag | variable | default | meaning |
|---|---|---|---|
| `--token` | `OXICACHE_TOKEN` | required | the shared secret clients present |
| `--capacity` | `OXICACHE_CAPACITY` | `1G` | memory budget; `K`/`M`/`G` suffixes |
| `--tcp-addr` | `OXICACHE_TCP_ADDR` | `0.0.0.0:4433` | TCP listener |
| `--http-addr` | `OXICACHE_HTTP_ADDR` | off | HTTP listener: the API, `/metrics`, `/hotkeys`, `/health` |
| `--unix-socket` | `OXICACHE_UNIX_SOCKET` | off | also listen on a Unix socket at this path |
| `--tls-cert` | `OXICACHE_TLS_CERT` | off | PEM with certificate chain and key; the TCP and HTTP listeners then speak TLS |
| `--snapshot` | `OXICACHE_SNAPSHOT` | off | keep the cache in this file across restarts |
| `--max-conns` | `OXICACHE_MAX_CONNS` | `10000` | open connections, of all listeners together |
| `--idle-timeout` | `OXICACHE_IDLE_TIMEOUT` | `300` | seconds until a silent connection is closed |

`RUST_LOG=warn` and the like set the log level.

### Container

```sh
docker build -t oxicache .
docker run --rm --network host --security-opt seccomp=unconfined -e OXICACHE_TOKEN=s3cret oxicache
```

Docker's default seccomp profile blocks io_uring, hence `seccomp=unconfined`; a profile that allows
the `io_uring_*` calls works too. Outside a container, set
`GLIBC_TUNABLES=glibc.malloc.tcache_count=1024`, as the image does, for less CPU under heavy
eviction.

### Unix socket

A client on the server's machine costs 15 to 30 % less server CPU per request over a Unix socket
than over loopback; from values of about 16 KB on, the same. Start the server with `--unix-socket /run/oxicache/sock` and give the Rust
client or the CLI that path as the address. The token is still needed, TLS is not used, and the
umask and the directory say who may connect. The TypeScript client cannot use it yet.

### TLS

With `--tls-cert` the TCP and HTTP listeners speak TLS 1.3, and clients say what to trust:

- CLI: `--tls-ca ca.pem`
- Rust: `Tcp::new(token).tls(Tls::trusting(ca_path)?)`
- TypeScript: `tcp({ ..., tls: true })` for the system's roots, or `tls: { ca }`

### Snapshots

With `--snapshot` the cache is saved on SIGTERM or SIGINT and loaded at the next start.

- Give the server time to save before it is killed (`docker stop -t`, `TimeoutStopSec`,
  `terminationGracePeriodSeconds`), or it starts empty.
- Each server needs a file of its own, in a directory that exists and has room for the cache. The
  file is LZ4-compressed where that helps, but not on tmpfs. An older server cannot load it.
- Saving and loading take a few MiB more memory than the capacity, on tmpfs with the file counted.
- The file holds the cached data unencrypted.

## Rust client

Values are any `Serialize` / `DeserializeOwned` type.

```rust
let cache = Cluster::connect([("cache-0", "127.0.0.1:4433")], "s3cret").await?;

cache.set("user:7", User { id: 7, name: "alice".into() }).await?;
cache.set("otp:7", 481_516).ex(Duration::from_secs(300)).await?;    // with a TTL
let user = cache.get::<User>("user:7").await?;                      // Option<User>
let deleted = cache.del("user:7").await?;                           // bool
let job = cache.getdel::<Job>("job:3").await?;                      // Option<Job>, and it is gone

// a lock: stored only if missing, so exactly one caller gets true
let mine = cache.set("lock:7", me).ex(Duration::from_secs(30)).if_absent().await?;

// one caller recomputes a missing key, the rest are told to wait
if let Lease::Won(token) = cache.get::<Feed>("feed:7").lease(Duration::from_secs(5)).await? {
    cache.set("feed:7", &load_feed(7).await).ex(Duration::from_secs(600)).lease(token).await?;
}

// counters: atomic, from 0 if the key is missing; the TTL is the first change's
let views = cache.incr("views:7", 1).await?;                        // i64
let seats = cache.decr("seats:7", 2).await?;                        // i64, may go below 0
let today = cache.incr("logins:7", 1).ex(Duration::from_secs(86_400)).await?;

// a rate limit: a token from every bucket, or from none
let minute = Duration::from_secs(60);
let buckets = [Bucket::new("invite:user:7", 10, minute), Bucket::new("invite:ip:::1", 30, minute)];
if let Tokens::Refused { retry_after, .. } = cache.take_tokens(&buckets).route("invite").await? {
    return too_many_requests(retry_after);
}

// many operations in one round trip
let mut b = Batch::new();
let user = b.get::<User>("user:7");
let hits = b.get::<u64>("hits:7");
b.set("seen:7", now)?;
let out = cache.batch(b).await?;
let (user, hits) = (out.get(user)?, out.get(hits)?);
```

Also: `.early(window)` after `.ex(ttl)` for early refresh, and `expire`, `persist` and `ttl` to
change or read a TTL without touching the value.

## TypeScript client

`tcp` is for Node 22+ and Bun, `http` for anywhere with `fetch`.

```ts
import { cluster, op } from "@oxicache/client";
import { tcp } from "@oxicache/client/transport/tcp"; // or http from "@oxicache/client/transport/http"

const cache = await cluster({
  servers: [{ name: "cache-0", addr: "127.0.0.1:4433" }],
  open: (host, port) => tcp({ host, port, token: "s3cret" }),
});

await cache.set("user:7", { id: 7, name: "alice" });
await cache.set("otp:7", 481516, { ttl: 300_000 });        // milliseconds
const user = await cache.get<User>("user:7");              // User | null
const deleted = await cache.del("user:7");                 // boolean
const job = await cache.getdel<Job>("job:3");              // Job | null, and it is gone

// a lock: stored only if missing, so exactly one caller gets true
const mine = await cache.add("lock:7", me, { ttl: 30_000 });

// one caller recomputes a missing key, the rest are told to wait
const l = await cache.get<Feed>("feed:7", { lease: 5_000 });
if (l.kind === "won") await cache.set("feed:7", await loadFeed(7), { ttl: 600_000, lease: l.token });

// counters: atomic, from 0 if the key is missing; the TTL is the first change's
const views = await cache.incr("views:7");                 // number
const seats = await cache.decr("seats:7", 2);              // number, may go below 0
const today = await cache.incr("logins:7", 1, { ttl: 86_400_000 });

// a rate limit: a token from every bucket, or from none
const r = await cache.takeTokens(
  [
    { key: "invite:user:7", capacity: 10, refillEveryMs: 60_000 },
    { key: "invite:ip:::1", capacity: 30, refillEveryMs: 60_000 },
  ],
  { route: "invite" },
);
if (!r.allowed) return tooManyRequests(r.retryAfterMs);

// many operations in one round trip
const [u, hits] = await cache.batch([
  op.get<User>("user:7"),
  op.get<number>("hits:7"),
  op.set("seen:7", Date.now()),
]);
cache.close();
```

Also: the `early` option for early refresh, and `expire`, `persist` and `ttl`.

## Counters

`incr` and `decr` work on any integer that `get` reads and `set` stores.

- Any other value is refused and left as it was, and so is a result past 64 bits, signed. The CLI's
  `set` stores strings, which do not count.
- A TTL is only for a counter the call creates; one that is there keeps its own.
- An evicted counter starts again from 0, so do not count here what must be exact.
- A call whose connection was lost is not re-sent, as it may have counted.

## Rate limits

A bucket allows `capacity` requests at once, then one per refill. A missing bucket is a full one, so
there is nothing to set up, and it expires once it is full again.

- Limits are not stored: every caller of a key should bring the same ones.
- With several servers, a call with several buckets needs a `route`, any string: its buckets live on
  the server that owns it. Give a key the same route everywhere. `del` and `ttl` do not find a routed
  bucket.
- `del(key)` fills a bucket, `ttl(key)` is how long until it is full; do not use `expire` on one.
- An evicted bucket starts full again. One in use, refusals included, is kept like any key being read.
- A call whose connection was lost is not re-sent: decide whether to let the request through when the
  cache cannot be reached.

## Clusters

List more servers and each key goes to one of them. Every client must use the same server names;
addresses may differ. Data is not replicated: a server that keeps failing is skipped until it is
back, and its keys go to the others meanwhile.

```rust
let cache = Cluster::builder(
    [("cache-0", "10.0.0.1:4433"), ("cache-1", "10.0.0.2:4433")],
    |_host, _port, _name| Tcp::new("s3cret"),
)
.failover(Failover { failures: NonZeroU32::new(3).unwrap(), retry: Duration::from_secs(10) })
.compress_above(4096) // LZ4 for larger values
.connect()
.await?;
```

```ts
const cache = await cluster({
  servers: [
    { name: "cache-0", addr: "10.0.0.1:4433" },
    { name: "cache-1", addr: "10.0.0.2:4433" },
  ],
  open: (host, port) => tcp({ host, port, token: "s3cret" }),
  failover: { failures: 3, retryMs: 10_000 },
  compressAbove: 4096, // LZ4 for larger values; the HTTP transport cannot read them
});
```

The servers can also come from DNS, looked up again on a timer. Use SRV records, which give each
server a stable name (on Kubernetes: a headless Service with a named port over a StatefulSet):

```rust
// needs the `dns` feature
let cache = Cluster::discover(Dns::srv("_oxicache._tcp.cache.example.com"), "s3cret").await?;
```

```ts
import { dns } from "@oxicache/client/dns"; // Node and Bun

const cache = await cluster({
  discover: dns({ srv: "_oxicache._tcp.cache.example.com" }),
  open: (host, port) => tcp({ host, port, token: "s3cret" }),
});
```

## Development

```sh
bun install            # installs the pre-commit hook, which runs what CI's main job does
bun test
cargo test --workspace
```

See also the [wire protocol](docs/protocol.md), to write another client, and the
[performance notes](docs/performance.md).
