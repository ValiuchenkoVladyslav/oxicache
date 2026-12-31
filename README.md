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
- **Clusters.** Servers in a zone split the keys by consistent hashing. Clients route and fail over, with no
  proxy and no extra service.
- **Several zones.** A client uses the servers of its own zone, and another zone only while that is down.
  A log in NATS or Kafka tells all zones what has changed.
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
server's share of the keys only.

## Settings

Each setting is a flag or an environment variable; the flag wins.

| flag | variable | default | meaning |
|---|---|---|---|
| `--token` | `OXICACHE_TOKEN` | required | the shared secret clients present, 1 to 4096 bytes; with `--http-addr` no line end or other control character, and no space at either end |
| `--zone` | `OXICACHE_ZONE` | required | the zone it is in, any label: see [clusters and zones](#clusters-and-zones) |
| `--name` | `OXICACHE_NAME` | the hostname | what it is called; must be unique in its zone |
| `--capacity` | `OXICACHE_CAPACITY` | `1G` | memory budget; `K`/`M`/`G` suffixes |
| `--tcp-addr` | `OXICACHE_TCP_ADDR` | `0.0.0.0:4433` | TCP listener |
| `--http-addr` | `OXICACHE_HTTP_ADDR` | off | HTTP listener: the API, `/metrics`, `/hotkeys`, `/health` |
| `--unix-socket` | `OXICACHE_UNIX_SOCKET` | off | also listen on a Unix socket at this path |
| `--tls-cert` | `OXICACHE_TLS_CERT` | off | PEM with certificate chain and key; the TCP and HTTP listeners then speak TLS |
| `--snapshot` | `OXICACHE_SNAPSHOT` | off | keep the cache in this file across restarts; [several servers need a log too](#snapshots) |
| `--log` | `OXICACHE_LOG` | off | [where servers tell each other what changed](#the-invalidation-log), with more settings there |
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

`charts/oxicache` is a Helm chart: one StatefulSet and one headless Service for each zone. Pod names become
server names.

```sh
helm install cache charts/oxicache --set image.repository=registry.example.com/oxicache \
  --set token.value=s3cret --set 'zones={eu-1a}' --set replicas=3 --set capacity=4G
```

Clients in the cluster look the servers of a zone up under its name, here
`_oxicache._tcp.cache-oxicache-eu-1a.<namespace>.svc.cluster.local`. See its [README](charts/oxicache/README.md),
also for several zones.

### TLS

With `--tls-cert` the TCP and HTTP listeners speak TLS 1.3, and clients say what to trust:

- CLI: `--tls-ca ca.pem`
- Rust: `Tcp::new(token).tls(Tls::trusting(ca_path)?)`
- TypeScript: `tcp({ ..., tls: true })` for the system's roots, or `tls: { ca }`

On SIGHUP the server reads the certificate again, for new connections. If it cannot be read, the old
one stays.

### Snapshots

With `--snapshot` the cache is saved on SIGTERM or SIGINT and loaded at the next start.

**With more than one server it needs an [invalidation log](#the-invalidation-log).** From that a server
that returns learns what changed while it was away, before it serves anything. Without a log it would come
back with values that were deleted, and nothing but the Helm chart checks this, since servers do not know of
each other.

With a log, a server starts empty all the same if it was away for more than an hour, if the log cannot be
reached, if it could not announce that it was leaving, or if the snapshot is not the one it left last. After a
crash it always does: a snapshot is deleted as it is loaded.

If the file's directory cannot be used, since it is missing or not writable, a server without a log does not
start. One with a log starts empty, logs an error, and saves nothing when it stops, however the directory is by
then: `oxicache_snapshot_up` is 0 in its [metrics](docs/protocol.md#metrics). It has to say so in the log first,
and does not start if it cannot reach that either.

- Give the server time to save before it is killed (`docker stop -t`, `TimeoutStopSec`,
  `terminationGracePeriodSeconds`), or it starts empty. With a log, up to 30 s come before that.
- The file needs a directory that exists and has room for the cache; in the systemd unit,
  `StateDirectory=oxicache` makes one for `--snapshot /var/lib/oxicache/snapshot`.
  The file is LZ4-compressed where that helps, but not on tmpfs.
- If the file is on a volume, do not let the server write to the empty mount point. Without a log it would run there
  while the volume is missing, and load what is outdated by then once the volume is back.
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
let seen = b.set("seen:7", now)?;
let out = cache.batch(b).await?;
let (user, hits) = (out.get(user)?, out.get(hits)?);
out.get(seen)?; // a write can fail by itself too
```

A batch is split over the servers of its keys, and one that fails costs the items it was sent. Each has
the error in its place, writes too, while the call succeeds with what the others answered. So look at the
result of every item. The call itself fails only if no server answered.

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

// many operations in one round trip; one that fails has the error in its place
const [u, hits, seen] = await cache.batch([
  op.get<User>("user:7"),
  op.get<number>("hits:7"),
  op.set("seen:7", Date.now()),
]);
if (u instanceof Error) throw u;                           // User | null from here on
if (seen instanceof Error) throw seen;                     // a write can fail by itself too
cache.close();
```

As with Rust, a server that fails costs its items of a batch and not the call, so look at every result.

Also: the `early` option for early refresh, and `expire`, `persist` and `ttl`.

## Counters

`incr` and `decr` work on any integer that `get` reads and `set` stores.

- Any other value is refused and left as it was, and so is a result past 64 bits, signed. The CLI's
  `set` stores strings, which do not count.
- A TTL is only for a counter the call creates; one that is there keeps its own.
- An evicted counter starts again from 0, so do not count here what must be exact.
- With several zones, each one counts for itself. A `set` or `del` of a counter removes it in all of them.
- A call whose connection was lost is not re-sent, as it may have counted.

## Rate limits

A bucket allows `capacity` requests at once, then one per refill. A missing bucket is a full one, so
there is nothing to set up, and it expires once it is full again.

- Limits are not stored: every caller of a key should bring the same ones.
- With several servers in a zone, a call with several buckets needs a `route`, any string: its buckets
  live on the server that owns it. Give a key the same route everywhere. `del` and `ttl` do not find a routed
  bucket.
- With several zones, a limit applies in each one separately.
- `del(key)` fills a bucket, `ttl(key)` is how long until it is full; do not use `expire` on one.
- An evicted bucket starts full again. One in use, refusals included, is kept like any key being read.
- A call whose connection was lost is not re-sent: decide whether to let the request through when the
  cache cannot be reached.

## Clusters and zones

Every server has a name and a zone, and tells clients both. Clients need the addresses only.

- **Within a zone**, servers split the keys. While one is away, its neighbours take over its keys.
- **Each zone is a cache of its own**, for the clients that are at home in it. A client uses another zone only
  while its own is down.

Another server in a zone adds capacity. Another zone keeps traffic within zones, and the cache up when a
whole zone fails. Servers never talk to each other: with several zones, or to keep what is cached across
restarts, they share an [invalidation log](#the-invalidation-log). [How clusters and zones
work](docs/clusters.md) explains all of this, with its tradeoffs.

One zone is a list of addresses, as in the examples above. Several are listed by name, in the order a client
is to turn to them:

```rust
let zones = Zones::new()
    .zone("eu-1a", ["10.0.1.1:4433", "10.0.1.2:4433"])
    .zone("eu-1b", ["10.0.2.1:4433", "10.0.2.2:4433"]);
let cache = Cluster::builder(zones, |_host, _port| Tcp::new("s3cret"))
    .home("eu-1a") // OXICACHE_ZONE by default, or else the first that is listed
    .compress_above(4096) // LZ4 for larger values
    .connect()
    .await?;
```

```ts
const cache = await cluster({
  zones: [
    { name: "eu-1a", servers: ["10.0.1.1:4433", "10.0.1.2:4433"] },
    { name: "eu-1b", servers: ["10.0.2.1:4433", "10.0.2.2:4433"] },
  ],
  home: "eu-1a", // OXICACHE_ZONE by default, or else the first that is listed
  open: (host, port) => tcp({ host, port, token: "s3cret" }),
  compressAbove: 4096, // LZ4 for larger values; the HTTP transport cannot read them
});
```

A client opens one connection to each server of the zone it uses, which counts towards `--max-conns`.

### Fills and updates

Other zones are told of an **update**, and not of a **fill**, so say which one it is:

- **The data has changed:** `set` the new value or `del` the key. Every other copy is deleted, in all zones.
- **You read it from the source after a miss:** `get` with a lease, and `set` with its token. Other copies
  stay, as they are still right.

With one zone a plain `set` does for both. With several, a client that fills its misses with a plain `set`
has the zones delete each other's copies.

| operation | what the other zones do |
|---|---|
| `set`, `del`, `getdel` | delete their copy |
| `expire` | the same if it shortens the TTL or finds no key |
| `set` with a lease, add, `persist`, reads | nothing |
| `incr`, `decr`, rate limits | nothing: each zone counts for itself |

A lock taken with add is one zone's as well: to have one for all zones, let all of its callers use the same
zone. `del` of it frees it in every zone.

### The invalidation log

Servers write what changed to **NATS JetStream** (2.11 or later) or **Kafka** (3.0 or later), and each
deletes what others have changed. It is keys, never a value.

```sh
oxicache-server --zone eu-1a --log nats://nats-0:4222,nats-1:4222,nats-2:4222
```

| flag | variable | default | meaning |
|---|---|---|---|
| `--log` | `OXICACHE_LOG` | off | some of the brokers: `nats://` or `kafka://`, or with TLS `nats+tls://` or `kafka+tls://` |
| `--log-prefix` | `OXICACHE_LOG_PREFIX` | `oxicache` | what the names of the streams or topics start with |
| `--log-replicas` | `OXICACHE_LOG_REPLICAS` | `3` | on how many brokers the servers keep the logs they create |
| `--log-queue` | `OXICACHE_LOG_QUEUE` | `64M`, or the capacity if less | memory, a part of the capacity, for what the log cannot take yet: each key and 10 bytes |
| `--log-user`, `--log-password` | `OXICACHE_LOG_USER`, `OXICACHE_LOG_PASSWORD` | off | how to log in |
| `--log-sasl` | `OXICACHE_LOG_SASL` | `scram-sha-512` | how Kafka is shown the password; also `scram-sha-256` or `plain` |
| `--log-credentials` | `OXICACHE_LOG_CREDENTIALS` | off | a NATS credentials file, in place of a user |
| `--log-ca` | `OXICACHE_LOG_CA` | the system's | PEM with the certificates to trust |
| `--log-cert` | `OXICACHE_LOG_CERT` | off | PEM with a certificate and its key to show to the broker |

- **Brokers.** Run at least three. Servers create the streams or topics, and refuse to start with one that is
  set up in a way that loses entries, such as by size. NATS needs a `max_payload` of at least 257 KiB, and
  Kafka a `max.message.bytes` of 512 KiB: by default both have more.
- **Keys can be read** by whoever can read from the brokers, for an hour or longer. If they have names or
  addresses in them, use TLS and a login there too.
- **Kafka and zones.** Give each broker the zone it is in as its `broker.rack`, by the name the servers have
  for it, and `org.apache.kafka.common.replica.RackAwareReplicaSelector` as its `replica.selector.class`.
  Servers then read from a broker in their own zone. Set `replica.fetch.wait.max.ms` to 50 as well, or a change
  takes [half a second](docs/clusters.md#kafka-and-rare-updates) to reach other zones when there are few.
- **Several caches on the same brokers,** such as one for each application or environment, need a `--log-prefix`
  each. With the same one they delete each other's keys.
- **Another log,** by its prefix or in other brokers, is for all servers at once. Those with different logs
  do not hear of each other's changes.
- **When the log is down,** servers go on. What changes meanwhile waits in the queue: with 10,000 different
  keys of 30 bytes a second, 64 MiB last almost 3 minutes. Once the log is back, each server sends it 10,000 of
  them a second, and new changes at once. Zones differ until the queue is empty, and longer for what it had no
  room for.
- **What to watch:** `oxicache_log_up`, `oxicache_log_queued`, `oxicache_log_behind_seconds`,
  `oxicache_log_dropped_total` and `oxicache_log_foreign_total` in [`/metrics`](docs/protocol.md#metrics). The
  last one grows if servers of different versions share a log. With `--snapshot` also `oxicache_snapshot_up`.

A single zone can do without a log. Then a stand-in keeps what it stored while the owner was away: if the
owner goes away again, clients can read those old values until their TTL ends.

### When something fails

What gives way on purpose rather than failing, and what can be wrong then, is in the
[regression policy](docs/regression.md).

- **One server:** its neighbours in the zone take over its keys. They start with none of them, and locks,
  counters and rate limits start anew.
- **A whole zone:** its clients turn to home first, and then to the others in the order they are listed. The
  zone they come to needs room for their load, and misses what only the other one had.
- **All zones:** calls fail, and clients try all of them again every 15 s.

A server is down at once if it refuses the connection or the file of its Unix socket is gone, and else after
two failures in a row. One that says nothing for 5 s while calls wait for it has failed too: set that with
`Tcp::silence` or `silenceMs`. The calls that find out wait for that long, or for up to half as long again.
After that none goes there, and a ping every 15 s finds out when it is back.

A server that refuses the token, or that does not speak the protocol, counts as down as well, and is used once
that is put right. A client also starts without it, if enough others of the zone are up and all that answer
have a log. Else it tries the next zone, and if there is none, the refusal is the error. A log is needed
because clients with another token may go on using that server: without one nothing would tell it what was
changed at the others, and they would read old values from it. With a `failover` of `None` or `null` a refusal
is always an error at the start.

As long as one server refuses some of the clients, those have its keys at another one. With a log an update by
either side still removes the other's copy. But counters, rate limits and leases are each side's own then,
and a lock can be held on both.

A client that is not at home returns once half of the servers there have been up for 30 s.

| `Failover` (Rust) | `failover` (TypeScript) | default | |
|---|---|---|---|
| `failures` | `failures` | 2 | failures in a row until a server is down |
| `retry` | `retryMs` | 15 s | how often one that is down gets a ping |
| `min_up` | `minUp` | 1 | servers a zone needs up to be up itself |
| `home_after` | `homeAfterMs` | 30 s | how long half of home has to be up before clients return |

With a `min_up` of 1, the last server of a failing zone gets all of its load before the zone is given up. Set
it to as many as can carry that, but to fewer than a zone has. Else a zone is down whenever one of its servers
restarts, and in an upgrade that is all zones at once.

**An update whose answer is lost** may have been made without the log being told. The client then deletes the
key through the next server, and the call fails. A `del` succeeds if that worked. Repeat an update that failed:
if no server could be reached at all, an old value may have stayed.

**Give entries a TTL** all the same. It is all that clears an old value when:

- the log lost an entry: the queue was full, a server crashed before it had sent it or stopped while the
  brokers were down, or they lost data that nobody had read yet;
- the source changed and nobody called `set` or `del`;
- the source has replicas, and an old value was read from one that lagged.

**Restarts** go one server after another in each zone, in all zones at once. Wait 20 s after each, for clients
to find that it is back before the next one stops. If its name has a new address then, wait for as long as DNS may
give the old one, too. The Helm chart does all this by itself. A zone with one server is down meanwhile: with one in
every zone, calls fail unless the zones take turns.

While a server is away, its share of the zone's keys is missed: a third with 3 servers, a tenth with 10. Without
a [snapshot](#snapshots) it is missed once more when the server is back.

Servers are refused, which is logged, and an error if it leaves none, when:

- two of one zone go by the same name, though a server that moved may be at its old address and its new one;
- one does not say what it is called;
- one is in another zone than it is listed for, or has no log although there are several zones. When a client
  starts, this is an error in the same cases as a refused token. Where the zone was given no name it always is
  one: which of them is the right one would depend on who answers first.

The TypeScript client logs this with `console`, as it does that a server refuses the token, that no zone is up,
and that an update could not be made up for. The Rust client does so with its `tracing` feature, and logs
nothing without. In both, `live()` names the servers in use.

### DNS

The addresses can also come from DNS, looked up again every 30 s, and at once when a server is down. Each zone has
a name of its own:

```rust
// needs the `dns` feature
let cache = Cluster::discover(Dns::srv("_oxicache._tcp.eu-1a.example.com"), "s3cret").await?;

let zones = Zones::new()
    .zone("eu-1a", Dns::srv("_oxicache._tcp.eu-1a.example.com"))
    .zone("eu-1b", Dns::srv("_oxicache._tcp.eu-1b.example.com"));
let cache = Cluster::builder(zones, |_host, _port| Tcp::new("s3cret")).connect().await?;
```

```ts
import { dns } from "@oxicache/client/dns"; // Node and Bun

const cache = await cluster({
  zones: [
    { name: "eu-1a", discover: dns({ srv: "_oxicache._tcp.eu-1a.example.com" }) },
    { name: "eu-1b", discover: dns({ srv: "_oxicache._tcp.eu-1b.example.com" }) },
  ],
  open: (host, port) => tcp({ host, port, token: "s3cret" }),
});
```

### Edge runtimes

Over HTTP the servers are listed with their names, since a client that lives for one request cannot ask every
one of them first. `cluster()` makes no request then. Each response is checked against the list, and a wrong
token fails the first call. A server that is silent holds up the calls that go to it for 5 s each, and none
once it is [down](#when-something-fails): `http({ …, silenceMs: 500 })` makes that shorter.

```ts
import { http } from "@oxicache/client/transport/http";

const cache = await cluster({
  zones: [
    { name: "a", servers: [{ name: "cache-a-0", addr: "10.0.1.1:4434" }] },
    { name: "b", servers: [{ name: "cache-b-0", addr: "10.0.2.1:4434" }] },
  ],
  open: (host, port) => http({ host, port, token: "s3cret" }),
});
await cache.set("user:7", user);
```

## Development

```sh
bun install            # installs the pre-commit hook, which runs what CI's main job does
bun test
cargo test --workspace
```

See also [how clusters and zones work](docs/clusters.md), [what gives way when something breaks](docs/regression.md)
and stays that way, the [wire protocol](docs/protocol.md), to write another client, and the
[performance notes](docs/performance.md).
