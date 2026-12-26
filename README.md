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
- **Clusters.** Servers in a zone split the keys by consistent hashing, and each zone holds a full copy.
  Clients route and fail over, with no proxy and no extra service.
- **Ready to operate.** Token auth, TLS 1.3, Prometheus metrics, a hot-key report, and restarts
  that keep the cache.

## Quick start

The server needs Linux 6.1 or later, with io_uring.

```sh
OXICACHE_TOKEN=s3cret cargo run --release -p oxicache-server -- --zone a --capacity 1G
```

Try it with the CLI:

```sh
export OXICACHE_TOKEN=s3cret
cargo run --release -p oxicache-cli -- set --ttl 30s greeting hello
cargo run --release -p oxicache-cli -- get greeting
cargo run --release -p oxicache-cli -- --help
```

It talks to one server (`--addr`): in a [cluster](#clusters-and-zones) it finds, sets and deletes that
server's share of the keys only, in that zone's copy.

## Settings

Each setting is a flag or an environment variable; the flag wins.

| flag | variable | default | meaning |
|---|---|---|---|
| `--token` | `OXICACHE_TOKEN` | required | the shared secret clients present, 1 to 4096 bytes |
| `--zone` | `OXICACHE_ZONE` | required | the zone it is in, any label: [each zone holds a full copy](#clusters-and-zones) |
| `--name` | `OXICACHE_NAME` | the hostname | what it is called; must be unique in the cluster |
| `--capacity` | `OXICACHE_CAPACITY` | `1G` | memory budget; `K`/`M`/`G` suffixes |
| `--tcp-addr` | `OXICACHE_TCP_ADDR` | `0.0.0.0:4433` | TCP listener |
| `--http-addr` | `OXICACHE_HTTP_ADDR` | off | HTTP listener: the API, `/metrics`, `/hotkeys`, `/health` |
| `--unix-socket` | `OXICACHE_UNIX_SOCKET` | off | also listen on a Unix socket at this path |
| `--tls-cert` | `OXICACHE_TLS_CERT` | off | PEM with certificate chain and key; the TCP and HTTP listeners then speak TLS |
| `--snapshot` | `OXICACHE_SNAPSHOT` | off | keep the cache in this file across restarts; [for a single server only](#snapshots) |
| `--max-conns` | `OXICACHE_MAX_CONNS` | `10000` | open connections, of all listeners together |
| `--idle-timeout` | `OXICACHE_IDLE_TIMEOUT` | `300` | seconds until a silent connection is closed |

`RUST_LOG=warn` and the like set the log level.

### systemd

The same unit does for every machine:

```ini
[Service]
ExecStart=/usr/local/bin/oxicache-server --capacity 4G
EnvironmentFile=/etc/oxicache/env
Environment=GLIBC_TUNABLES=glibc.malloc.tcache_count=1024
ExecReload=/bin/kill -HUP $MAINPID
```

```sh
# /etc/oxicache/env
OXICACHE_TOKEN=s3cret
OXICACHE_ZONE=a
```

### Container

```sh
docker build -t oxicache .
docker run --rm --network host --security-opt seccomp=unconfined \
  -e OXICACHE_TOKEN=s3cret -e OXICACHE_ZONE=a -e OXICACHE_NAME=cache-0 oxicache
```

Set the name, since a container's hostname can change when it is recreated, and its keys would move.

Docker's default seccomp profile blocks io_uring, hence `seccomp=unconfined`; a profile that allows
the `io_uring_*` calls works too. Newer kernels count io_uring's memory, about 40 KiB for each CPU of
each server, towards what their user may lock unless that is root: where that comes to more than the
usual 8 MiB, raise the limit (`--ulimit memlock=-1`, `LimitMEMLOCK=`). Outside a container, set
`GLIBC_TUNABLES=glibc.malloc.tcache_count=1024`, as the image does, for less CPU under heavy
eviction.

### Unix socket

A client on the server's machine costs 15 to 30 % less server CPU per request over a Unix socket
than over loopback; from values of about 16 KB on, the same. Start the server with
`--unix-socket /run/oxicache/sock` and give a client or the CLI that path as the address;
the TypeScript client takes it over `tcp`, not `http`.
The token is still needed, TLS is not used, and the umask and the directory say who may connect.

### Kubernetes

`charts/oxicache` is a Helm chart: one StatefulSet per zone, and one headless Service for all of them.
Pod names become server names.

```sh
helm install cache charts/oxicache --set image.repository=registry.example.com/oxicache \
  --set token.value=s3cret --set 'zones={eu-1a,eu-1b}' --set replicas=2 --set capacity=4G
```

Clients in the cluster look the servers up under one name, `_oxicache._tcp.cache-oxicache.<namespace>.svc.cluster.local`.
See its [README](charts/oxicache/README.md).

### TLS

With `--tls-cert` the TCP and HTTP listeners speak TLS 1.3, and clients say what to trust:

- CLI: `--tls-ca ca.pem`
- Rust: `Tcp::new(token).tls(Tls::trusting(ca_path)?)`
- TypeScript: `tcp({ ..., tls: true })` for the system's roots, or `tls: { ca }`

On SIGHUP the server reads the certificate again, for new connections. If it cannot be read, the old
one stays.

### Snapshots

With `--snapshot` the cache is saved on SIGTERM or SIGINT and loaded at the next start.

**Use it only if there is exactly one server.** One of several misses what clients change while it is
away, and would come back with values that were deleted. Without a snapshot it comes back empty and
[fills up from the other zone](#when-something-fails). Servers do not know of each other, so nothing but the
Helm chart checks this.

- Give the server time to save before it is killed (`docker stop -t`, `TimeoutStopSec`,
  `terminationGracePeriodSeconds`), or it starts empty.
- The file needs a directory that exists and has room for the cache; in the systemd unit,
  `StateDirectory=oxicache` makes one for `--snapshot /var/lib/oxicache/snapshot`.
  The file is LZ4-compressed where that helps, but not on tmpfs.
- Saving and loading take a few MiB more memory than the capacity, on tmpfs with the file counted.
- The file holds the cached data unencrypted.

## Rust client

Values are any `Serialize` / `DeserializeOwned` type.

```rust
let cache = Cluster::connect(["127.0.0.1:4433"], "s3cret").await?;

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
  servers: ["127.0.0.1:4433"],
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
- With several servers in a zone, a call with several buckets needs a `route`, any string: its buckets
  live on the server that owns it. Give a key the same route everywhere. `del` and `ttl` do not find a routed
  bucket.
- `del(key)` fills a bucket, `ttl(key)` is how long until it is full; do not use `expire` on one.
- An evicted bucket starts full again. One in use, refusals included, is kept like any key being read.
- A call whose connection was lost is not re-sent: decide whether to let the request through when the
  cache cannot be reached.

## Clusters and zones

Every server has a name and a zone, and tells clients both. Clients need the addresses only.

- **Within a zone**, servers split the keys.
- **Each zone holds a full copy.** What a server that is down had is read from another zone.

| servers | what you get |
|---|---|
| 1 in `a` | one node |
| 3 in `a` | one copy, split three ways |
| 1 in `a`, 1 in `b` | two copies |
| 2 in `a`, 2 in `b` | two copies, each split two ways |

Another server in a zone adds capacity. Another zone adds a copy, and one more write per `set`.
Leave spare memory and capacity in each zone: when a server fails, another zone answers for its
keys. Each client process opens one connection per server, in every zone, which counts towards
`--max-conns`.

```rust
// Cluster::connect(addresses, token) is the short form
let cache = Cluster::builder(
    ["10.0.1.1:4433", "10.0.2.1:4433"],
    |_host, _port| Tcp::new("s3cret"),
)
.zone("a") // the one this client is in; OXICACHE_ZONE by default
.failover(Failover { failures: NonZeroU32::new(3).unwrap(), retry: Duration::from_secs(10) })
.compress_above(4096) // LZ4 for larger values
.connect()
.await?;
```

```ts
const cache = await cluster({
  servers: ["10.0.1.1:4433", "10.0.2.1:4433"],
  open: (host, port) => tcp({ host, port, token: "s3cret" }),
  zone: "a", // the one this client is in; OXICACHE_ZONE by default
  failover: { failures: 3, retryMs: 10_000 },
  compressAbove: 4096, // LZ4 for larger values; the HTTP transport cannot read them
});
```

A client that is told no zone reads from the one that has answered fastest so far.

`confirm` is how many zones have to confirm a `set`, `del`, `expire` or `persist`: a number, or all of them
(`.confirm(Confirm::All)`, `confirm: "all"`). If fewer do, the call fails with `Error::Unconfirmed` or an
`UnconfirmedError` that names the zones that are missing, and can be repeated. If the zone the client reads
from is what failed, the error is that server's own, such as a lost connection. Ask for all in a process
that ends with the request, as in a Lambda: it is not there later to
[make up for what a server missed](#when-something-fails). While a zone is down every such call fails.

### What goes where

The *own* zone is the client's. The *home* zone is the one whose name sorts first, up or not, and is the
same for every client.

| operation | where it goes |
|---|---|
| `get`, `ttl` | own zone; on a miss or an error, one other zone |
| `get` with a lease | the same; the lease is the own zone's, for what neither has |
| `set`, `expire`, `persist` | every zone; waits for the own one, or as many as `confirm` says |
| `del` | every zone; waits for all that are up, and fails if one does not confirm |
| `set` with a lease | the zone that gave the lease, then the others |
| add, `getdel`, `incr`, `decr` | home zone; if it changed the key, the other copies are deleted |
| rate limits | home zone only |
| a batch | each item as it would go alone |

`cache.flush()` waits for what calls did not: the writes to the other zones.

A server takes values of up to its whole `--capacity`, however many cores it has, and no request may be over
64 MiB. It evicts others to make room, and the value itself if there is not enough memory: the program and its
connections need a few MiB of the capacity too, and over HTTP a value is held twice while it comes in. A value
that is too large is refused, and what its key had is gone: a reader gets a miss, not the old value. If the
servers of another zone are larger and took it, it is read from there. With more than 64 MiB of capacity in
every server, none refuses what another takes.

What a read finds in the other zone only, it copies into its own, unless something is there by then. The
copy lives for a minute at most, and no longer than the original. Integers are left out, as they may be
counters.

With several zones, `early` refreshes less often than with one: a `get` that is told to refresh in its own
zone asks another first, which decides for itself. To have hot keys refreshed early, read them with a
lease, which asks one zone only.

### When something fails

- **One server:** its keys are read from another zone, wherever they are there. In the home zone its
  neighbours take over what only that zone decides: locks, counters and rate limits start anew there.
  With one zone they take over everything.
- **A whole zone:** reads and writes use the remaining ones.
- **The whole home zone:** add, `getdel`, counters and rate limits fail until it returns. A client
  that *starts* while the whole home zone is down has never heard of it and takes the next zone for
  home, until a server of it answers. So does one that follows DNS, once no server of the home zone was in
  three answers in a row: list servers that are down for as long as they are to come back.

A server is taken for down at once if it refuses the connection or the file of its Unix socket is gone, and
else after `failures` in a row. One that says nothing for 5 s while calls wait for it has failed too, as one
that lost its power or its network does; set the limit with `Tcp::silence` or `silenceMs`. The calls that
find that out wait that long; with one zone a read is sent once more over TCP, to the same server, and can
wait twice as long or more. After that none goes there, unless no other server can take it, as with a
counter while the whole home zone hangs: each of those waits as long. A ping every `retry` finds out when
the server is back.

**A server that comes back** is empty, or has missed changes if only the network was cut. A client remembers
the keys of every write and delete that a server did not confirm, up to 32 MiB of them. Once the server
answers again, the client deletes them in every zone at once, whether the server still had them or not, as an
old value may have been copied. Only then it uses the server. The next read fills them again, so everything
written while a server was down is read from the source once after it is back.

- What was set with a TTL that has run out by then is not deleted in the other zones.
- Counters, and locks taken with add, stay as they are at home. But if a client gives a lock back with `del`
  while a server of another zone is down, and another client takes it before the server is back, that lock is
  deleted too. The same goes for a counter that was set or deleted meanwhile.

**Give entries a TTL** all the same. It is all that clears an old value when:

- the network was cut and the client that made the change has ended, and its list with it;
- the list was full;
- another client reads from a server that was cut off, until the one that made the change has reached it;
- a value was copied at the moment another client deleted it. That copy is gone within a minute;
- a server was added and later taken away: the others still have what they held before it came.

And some things are lost whatever clients do:

- If all zones are down at once, so is everything, and the source takes the full load.
- With one zone, each restart loses that server's keys, as there is nowhere to read them from.

**To upgrade,** restart a few servers at a time and one zone after another. A good hit rate in the zone you
have restarted does not mean that it has its copy back: what it copied goes after a minute, and only what
was written since stays. So wait about as long as your entries live before the next zone, or watch the load
on the source as you go on. The [chart's README](charts/oxicache/README.md#upgrades) has the steps.

Two clients that change one key at once can leave each zone with the value of another. That goes for
leases too: the value reaches the other zones a moment after the lease's own, where it may land after a
delete that another client made in between.

Servers are refused, and an error is logged or returned, when:

- two go by the same name, though a server that moved may be at its old address and its new one;
- one does not say what it is called;
- one given with a name and a zone turns out to be another.

### DNS

The addresses can also come from DNS, looked up again on a timer. One SRV name does for all zones:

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

### Edge runtimes

Over HTTP the list has the names and zones too, since a client that lives for one request cannot ask
every server first. `cluster()` makes no request then. Each response is checked against the list, and a
wrong token fails the first call. A server that is silent holds up only the calls that go to it, for 5 s
each before another zone is read, and none once it is [taken for down](#when-something-fails):
`http({ …, silenceMs: 500 })` makes that shorter.

```ts
import { http } from "@oxicache/client/transport/http";

const cache = await cluster({
  servers: [
    { name: "cache-a-0", zone: "a", addr: "10.0.1.1:4434" },
    { name: "cache-b-0", zone: "b", addr: "10.0.2.1:4434" },
  ],
  open: (host, port) => http({ host, port, token: "s3cret" }),
});
await cache.set("user:7", user);
ctx.waitUntil(cache.flush()); // the runtime stops with the request
```

A client that ends with the request cannot repeat later what a server missed. Set `confirm: "all"` where an
old value would do harm, and handle the error.

## Development

```sh
bun install            # installs the pre-commit hook, which runs what CI's main job does
bun test
cargo test --workspace
```

See also the [wire protocol](docs/protocol.md), to write another client, the
[performance notes](docs/performance.md), and the [decisions](docs/adr) behind it.
