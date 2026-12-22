# oxicache - In-memory cache server in Rust

- **Adaptive eviction.** CAR (ARC's balance between recent and frequent keys, on CLOCK queues)
  in a sharded, mostly lock-free engine (one shard per CPU) under a fixed memory budget: reads
  take no lock, writes take their shard's mutex only. What ARC must remember about evicted
  keys lives in the index's free slots, so it costs no memory, and the policy learns per shard
  whether a key read once is worth keeping.
- **Probabilistic early refresh.** A write with a TTL can also ask for XFetch (Vattani et al.,
  VLDB 2015) over a window about as long as the value takes to recompute: near the deadline a
  read is now and then answered as a miss, more often the nearer it is, so one reader refreshes
  the key before it expires while the rest still hit, and a hot key's readers do not all miss
  at once.
- **Leases.** As in Facebook's memcache (NSDI 2013): of the readers that miss a key, the first
  is handed a token to recompute it and the rest are told to retry in a few ms, so one
  recomputes rather than all. A write or delete of the key cancels the token, so a slow refill
  computed from old data cannot land after an invalidation. Combined with early refresh, one
  reader refreshes a hot key while the rest keep reading it. The clients expose the two steps:
  `get(..).lease(..)` then `set(..).lease(token)` in Rust, `get(k, { lease })` then
  `set(k, v, { lease: token })` in TypeScript.
- **ADD for locks and deduplication.** `ADD` stores a value only if the key is not cached, and
  says whether it did; the look and the store are one step, so of several clients racing to add
  a key exactly one wins. With a TTL it is a lock that frees itself if its holder dies:
  `set(..).ex(ttl).if_absent()` in Rust, `add(k, v, { ttl })` in TypeScript.
- **Millisecond TTLs.** `SETEX` gives an entry a time to live; `EXPIRE`, `PERSIST` and `TTL`
  change it, take it off and read it back without touching the value, as memcached's `touch`
  does. Expired entries go before live ones are evicted: every eviction checks both queue fronts, and a shard is searched whole for
  them at most once per quarter of its entries in writes, so one that expired since may wait.
- **The capacity bounds the process.** A chunk is as long as its entry (rounded up to 16
  bytes), chunks of every size are carved from one pool, and entries are moved out of sparsely
  used memory so that it can be reused, or returned, whole; values over 64 KiB get pages of
  their own, given back when they go. What is resident and holds no entry is taken off the
  budget, and so is what the process's peaks come to beyond the capacity, the few MiB the
  program takes and 2 MiB more: the cache makes room for the buffers of requests under way
  instead of growing past its limit.
- **Warm restarts.** With `--snapshot` the cache is written to a file, on tmpfs or on disk, at
  shutdown and loaded at startup, without the process growing by it and at no cost in between.
- **Protocols.** Binary frames over TCP, and the same frames over HTTP/1.1 for edge runtimes and
  lambdas that only have `fetch`. Both serve one cache.
- **Pipelining and batches.** Requests on a connection are answered in order, so clients
  pipeline freely; a `BATCH` carries up to 65 536 GET/SET/SETEX/SETXF/ADD/DEL/GETDEL/LEASEGET/LEASESET/EXPIRE/PERSIST/TTL ops in one round trip and
  answers each as it would be answered alone, so one refused item does not affect the rest.
- **Token auth, optionally over TLS.** A shared token is required on every connection; there is
  no unauthenticated mode. `OXICACHE_TLS_CERT` puts both listeners on TLS 1.3.
- **Prometheus metrics.** `GET /metrics` reports hits/misses, evictions, expiries, auth failures, bytes
  and items used against capacity, open connections, and uptime.
- **Hot keys.** `GET /hotkeys` (`oxicache-cli hot`) names the keys that got the most requests in
  the last minute or two, with their share of the load: in a cluster, the key that overloads one
  server. Always on: one receive in 128 is sampled, which costs about 2 ns a receive.
- **Encoding.** Both clients store values as plain MessagePack, so they read each other's
  data. Over TCP they can store large ones LZ4-compressed ([below](#compression)).
- **Clusters.** Several servers behind one keyspace, spread by consistent hashing in the client,
  as with memcached. Both clients use the same ring, over a list of servers or the ones DNS names.
- **Reconnects and failover.** TCP clients reconnect lazily, with backoff, and re-issue
  in-flight calls once where that cannot change their answer: unsent ones, and reads. A cluster drops a server that keeps failing and lets it back in later.
- **Bounded by default.** 10 000 connections and a 300 s idle timeout out of the box, 64 MiB
  frames, and an authentication deadline on every new connection.

## Run

Every setting is a command-line flag or its environment variable; when both are set, the flag
wins. `oxicache-server --help` lists them.

```sh
OXICACHE_TOKEN=s3cret cargo run --release -p oxicache-server -- --http-addr 0.0.0.0:4434 --capacity 1G
```

| flag | variable | default | meaning |
|---|---|---|---|
| `--tcp-addr` | `OXICACHE_TCP_ADDR` | `0.0.0.0:4433` | address the TCP front end listens on |
| `--http-addr` | `OXICACHE_HTTP_ADDR` | unset (HTTP off) | also serve the HTTP API on this address |
| `--capacity` | `OXICACHE_CAPACITY` | `1G` | memory budget for cached entries; `K`/`M`/`G` suffixes |
| `--token` | `OXICACHE_TOKEN` | required | the shared secret; must not be empty |
| `--idle-timeout` | `OXICACHE_IDLE_TIMEOUT` | `300` | close a connection that sends nothing for this many seconds |
| `--max-conns` | `OXICACHE_MAX_CONNS` | `10000` | at most this many open connections, TCP and HTTP together |
| `--tls-cert` | `OXICACHE_TLS_CERT` | unset (plain) | PEM file with the server's certificate chain and private key; set, both listeners speak TLS |
| `--snapshot` | `OXICACHE_SNAPSHOT` | unset (start empty) | keep the cache in this file across restarts ([below](#warm-restarts)) |

The server logs to stdout, from `info` up; `RUST_LOG` changes that (`RUST_LOG=warn`). At startup it
raises its soft limit on open files to what `--max-conns` takes; it warns if the hard limit
(`ulimit -Hn`, systemd's `LimitNOFILE`) is below that.

On glibc systems, run the server with `GLIBC_TUNABLES=glibc.malloc.tcache_count=1024` — worth up
to −20 % server CPU per request under eviction-heavy load (docs/performance.md). The `Dockerfile`
already sets it, so only bare-metal deployments need to.

### Warm restarts

`--snapshot /run/oxicache/snapshot` (tmpfs: survives the process, not the machine) or
`--snapshot /var/lib/oxicache/snapshot` (disk: survives both) keeps the cache across restarts:

- On SIGTERM or SIGINT, once connections have drained (2 s at most), every unexpired entry is
  written to the file and its memory given back as it is, so that file and process together stay
  within what the process took before, on tmpfs too. The file appears under its name once it is
  complete; a save that fails or is killed leaves a cold start. It carries a CRC-32 per MiB (or
  larger entry); a part that does not match when it is loaded is left out, with a warning.
- At startup the file is loaded before the listeners open, so clients are refused, not kept
  waiting, meanwhile. It is removed as loading begins, so it is never loaded twice, and tmpfs
  memory is given back as it is read. Capacity and CPU count may have changed. With less capacity
  the entries nearest to eviction are left out. So are a few at the same capacity if the cache was
  full: keys fall into other shards than before, and a shard given more than it holds drops its
  coldest. That is next to none for small values, more the larger the values are for a shard (the
  capacity over the CPU count). The log says how many (`left_out`).
- The file is one server's, held through a `.lock` beside it from start to exit. A server started
  while another holds it, such as the one it replaces, waits for that one to save and then loads
  what it left. So a rollout that waits for the new server before it stops the old one needs a
  file for each.
- TTLs keep running in between, by the wall clock. What expired meanwhile is loaded and then goes
  as expired entries always do. Leases do not survive.

A 1 GiB cache on tmpfs took 0.4 s to save and 0.8 to 1.6 s to load on 4 cores; a disk takes as long
as it takes to write. Give the process that long before it is killed (`docker stop -t`,
`TimeoutStopSec`, `terminationGracePeriodSeconds`). The directory must exist and be
writable, or the server refuses to start; it also does if there is anything else at that path,
which it leaves alone. Use a directory of the server's own rather than one others can write to,
such as `/dev/shm` itself. It needs room for the cache: Docker's `/dev/shm` is 64 MiB unless
`--shm-size` says otherwise, and goes with the container, so mount a volume or a host tmpfs. The
file holds the cached data unencrypted, readable by its owner alone.

### Container

The `Dockerfile` builds the release binary and ships it on distroless (`gcr.io/distroless/cc-debian13`: glibc and nothing else, no shell, runs as a non-root user), for podman or docker:

```sh
podman build -t oxicache .
podman run --rm --network host -e OXICACHE_TOKEN=s3cret oxicache
```

The server needs io_uring. If it stops at startup with `setting up io_uring: ...`, the
container's seccomp profile refuses it (Docker's default profile does): run it under a profile
that allows `io_uring_setup`, `io_uring_enter` and `io_uring_register`. Outside containers the
`kernel.io_uring_disabled` sysctl must be 0, or 1 with the server's group in
`kernel.io_uring_group`.

Prefer `--network host` for a cache: rootless port mapping routes every byte through the `pasta`
userspace proxy, which caps throughput well below what the server can do (docs/performance.md).
With TLS, mount the PEM and point `OXICACHE_TLS_CERT` at it:
`-v ./server.pem:/server.pem:ro,Z -e OXICACHE_TLS_CERT=/server.pem`.

### CLI

```sh
cargo run --release -p oxicache-cli -- set a 1 b 2
cargo run --release -p oxicache-cli -- set --ttl 30s session x   # ms, s, m, h, d; bare = seconds
cargo run --release -p oxicache-cli -- set --ttl 1h --early 2s page x   # refreshed early, at random
cargo run --release -p oxicache-cli -- get a b c
cargo run --release -p oxicache-cli -- add --ttl 30s lock:7 me     # stored only if missing: "stored" or "exists"
cargo run --release -p oxicache-cli -- del a
cargo run --release -p oxicache-cli -- getdel b                  # prints the value it deleted
cargo run --release -p oxicache-cli -- expire 1h session         # new TTL, value kept
cargo run --release -p oxicache-cli -- persist session           # no TTL any more
cargo run --release -p oxicache-cli -- ttl session a             # "3599871ms", "no expiry" or "(nil)"
cargo run --release -p oxicache-cli -- bench --conns 8 --pipeline 16 --batch 16
cargo run --release -p oxicache-cli -- stats --http-addr 127.0.0.1:8080       # /metrics, readable; --raw for Prometheus text
cargo run --release -p oxicache-cli -- hot --http-addr 127.0.0.1:8080         # the keys with the most requests lately
cargo run --release -p oxicache-cli -- --addr cache.internal:4433 --tls-ca ca.pem get a
```

It reads the token from `--token` / `OXICACHE_TOKEN` and the address from `--addr` /
`OXICACHE_ADDR`; a flag wins over its variable.

## Rust client

`get`/`set`/`del`/`getdel` act on one key; `batch` sends any mix of them in one round trip. Keys are any
bytes; values are any `Serialize` type in and any `DeserializeOwned` type out. `get` and `set` return
builders: options chain after them (`.ex(ttl)`, `.early(window)`, `.lease(token)`, `.if_absent()`),
each optional, and the compiler rejects ones that don't apply (`.early` before `.ex`, `.ex` on a get,
`.lease` with `.if_absent`).

```rust
// one server is a cluster of one; for more, and for settings, see Clusters
let client = Cluster::connect([("cache-0", "127.0.0.1:4433")], "s3cret").await?;

#[derive(Serialize, Deserialize)] struct User { id: u64, name: String }
client.set("user:7", User { id: 7, name: "alice".into() }).await?;
client.set("otp:7", 481_516).ex(Duration::from_secs(300)).await?;   // gone after 5 minutes
// gone after an hour; reads in its last seconds miss now and then, so one reader refreshes it
client.set("page:/", &html).ex(Duration::from_secs(3600)).early(Duration::from_secs(2)).await?;
let user = client.get::<User>("user:7").await?;      // Option<User>
let gone = client.del("user:7").await?;              // bool
let job = client.getdel::<Job>("job:3").await?;      // Option<Job>, removed in the same step
// stored only if the key is missing (ADD): of racing callers exactly one gets true
let mine = client.set("lock:7", me).ex(Duration::from_secs(30)).if_absent().await?;  // bool
// a new TTL, none, or how long is left, keeping the value (memcached's touch)
let cached = client.expire("otp:7", Duration::from_secs(600)).await?;  // bool
let cached = client.persist("otp:7").await?;                          // bool
let left = client.ttl("otp:7").await?;   // Option<Expiry>: None | Some(Never) | Some(In(d))

// one caller computes a missing key; the rest wait for its value (leases)
// Lease::Hit(v) | Won(token) | Wait(d) | Miss
if let Lease::Won(token) = client.get::<Feed>("feed:7").lease(Duration::from_secs(5)).await? {
    client.set("feed:7", &load_feed(7).await).ex(Duration::from_secs(600)).lease(token).await?; // false: invalidated meanwhile
}

// any mix of ops in one round trip, answered in order; each op hands back a
// typed Slot that reads its own result out of the Outcome
let mut b = Batch::new();
let user = b.get::<User>("user:7");                  // Slot<Option<User>>
b.set("seen:7", now)?;                               // Slot<()>; encodes here
b.set_ex("lock:7", 1, Duration::from_secs(10))?;     // with a TTL
b.set_ex_early("feed:7", &feed, Duration::from_secs(3600), Duration::from_millis(300))?;
let hits = b.get::<u64>("hits:7");
let dropped = b.del("tmp:7");                        // Slot<bool>
let taken = b.getdel::<String>("once:7");            // Slot<Option<String>>
let first = b.add_ex("seen:msg:9", 1, Duration::from_secs(3600))?;  // Slot<bool>: stored?
let out = client.batch(b).await?;
let (user, hits, dropped) = (out.get(user)?, out.get(hits)?, out.get(dropped)?);
```

## TypeScript client

`packages/client-ts` reaches each server through a pluggable `Transport`:

- `@oxicache/client/transport/tcp` — a `node:net` socket (`node:tls` with `tls`), with the same
  framing and pipelining as the Rust client. Node 22+ and Bun. A connect (and TLS handshake)
  that takes longer than `connectTimeoutMs` (5 s by default) fails like a refused one.
- `@oxicache/client/transport/http` — one `fetch` per call against the server's HTTP listener.
  Runs wherever `fetch` does: Bun, Node 22+, edge runtimes, lambdas.

```ts
import { cluster, op } from "@oxicache/client";
import { tcp } from "@oxicache/client/transport/tcp";
import { http } from "@oxicache/client/transport/http";

// one server is a cluster of one; for more, and for settings, see Clusters
const c = await cluster({
  servers: [{ name: "cache-0", addr: "127.0.0.1:4433" }],
  open: (host, port) => tcp({ host, port, token: "s3cret" }),
});
// or, from an edge function, against the HTTP listener:
const c = await cluster({
  servers: [{ name: "cache-0", addr: "cache.internal:4434" }],
  open: (host, port) => http({ host, port, token: "s3cret" }),
});

await c.set("user:7", { id: 7, name: "alice", joined: new Date() });
await c.set("otp:7", 481516, { ttl: 300_000 });   // TTL in milliseconds; gone after 5 minutes
await c.set("page:/", html, { ttl: 3_600_000, early: 2_000 });   // and early refresh over ~2 s (XFetch)
const u = await c.get<User>("user:7");   // User | null
const gone = await c.del("user:7");      // boolean
const job = await c.getdel<Job>("job:3"); // Job | null, removed in the same step
// stored only if the key is missing (ADD): of racing callers exactly one gets true
const mine = await c.add("lock:7", me, { ttl: 30_000 });  // boolean
// a new TTL, none, or how long is left, keeping the value (memcached's touch)
await c.expire("otp:7", 600_000);        // boolean: cached?
await c.persist("otp:7");                // boolean: cached?
const left = await c.ttl("otp:7");       // ms left, Infinity for no expiry, null if not cached
// one caller computes a missing key; the rest wait for its value (leases)
const l = await c.get<Feed>("feed:7", { lease: 5_000 });  // {kind: "hit" | "won" | "wait" | "miss", ...}
if (l.kind === "won") await c.set("feed:7", await loadFeed(7), { ttl: 600_000, lease: l.token });  // false: invalidated

// any mix of ops in one round trip, answered in order and typed by position
const [user, , , hits, dropped] = await c.batch([
  op.get<User>("user:7"),                // User | null
  op.set("seen:7", Date.now()),          // undefined
  op.set("lock:7", 1, { ttl: 10_000 }),  // undefined; with a TTL (and `early`, as for set)
  op.get<number>("hits:7"),              // number | null
  op.del("tmp:7"),                       // boolean
  op.getdel<string>("once:7"),           // string | null
  op.add("seen:msg:9", 1, { ttl: 3_600_000 }),  // boolean: stored?
]);
const users = await c.batch(ids.map((id) => op.get<User>(`user:${id}`)));  // (User | null)[]
c.close();
```

## Compression

A client can store values whose MessagePack is longer than a threshold LZ4-compressed, when that
makes them smaller. It is a setting of the whole cluster, off by default, and the servers know
nothing of it.

```rust
let cache = Cluster::builder(servers, |_host, _port, _name| Tcp::new("s3cret"))
    .compress_above(4096)                             // bytes
    .connect()
    .await?;
```

```ts
const c = await cluster({
  servers,
  open: (host, port) => tcp({ host, port, token: "s3cret" }),
  compressAbove: 4096,                                // bytes
});
```

- The threshold is about writing only. Every TCP client, Rust or TypeScript, decompresses what it
  finds compressed, so clients can have different thresholds or none. Clients from before this
  feature cannot: update every reader before setting a threshold.
- The HTTP transport has no LZ4 (it is meant for edge runtimes). Setting a threshold over HTTP alone
  is an error, and a value read compressed is logged with `console.error` and answered as a miss, so do not set a
  threshold for keys that are read over HTTP. A `getdel` there still removes the value.
- A value over 64 MiB before compression is never compressed, nor decompressed.
- In TypeScript it comes from `lz4-napi`, a native addon the TCP transport loads: a bundler must
  leave that package external.

## Clusters

Each key belongs to exactly one server, chosen by consistent hashing in the client. The servers
know nothing of each other: no proxy, no replication and no data failover.

```rust
let cache = Cluster::connect(
    [("cache-0", "10.0.0.1:4433"), ("cache-1", "10.0.0.2:4433"), ("cache-2", "10.0.0.3:4433")],
    "s3cret",
).await?;
cache.set("user:7", &user).await?;                   // goes to whichever server owns the key
let user = cache.get::<User>("user:7").await?;
let out = cache.batch(b).await?;                     // one request per server, answered in order
cache.node_for("user:7");                            // "cache-1"
cache.live();                                        // the servers still in the ring
```

```ts
import { cluster } from "@oxicache/client";
import { tcp } from "@oxicache/client/transport/tcp";

const c = await cluster({
  servers: [
    { name: "cache-0", addr: "10.0.0.1:4433" },
    { name: "cache-1", addr: "10.0.0.2:4433" },
    { name: "cache-2", addr: "10.0.0.3:4433" },
  ],
  open: (host, port) => tcp({ host, port, token: "s3cret" }),       // or http, for HTTP listeners
});
await c.set("user:7", user);
c.nodeFor("user:7");                                  // "cache-1"
c.live();
```

A server's **name** decides which keys it holds, so every
client has to use the same names; they are compared as they are, case included. The **address** is only
where this client connects, and clients may reach one server at different ports or host names. An edge
function shares the cluster above over HTTP:

```ts
const c = await cluster({
  servers: [
    { name: "cache-0", addr: "cache-0.example.com:4434" },
    { name: "cache-1", addr: "cache-1.example.com:4434" },
    { name: "cache-2", addr: "cache-2.example.com:4434" },
  ],
  open: (host, port) => http({ host, port, token: "s3cret" }),
});
```

An address is `host:port`, with an IPv6 address in brackets. The Rust client looks a host name up again on every reconnect. Giving two
servers one name, or one address two names, is an error.

### Settings

Settings of the cluster stand beside its servers: `failover` (what to do with a server that cannot
be reached) and the compression threshold. Those of one server's connection (its token, TLS, the
keepalive interval) are what `open` answers for it, given its host, port and name, so servers can
differ in them:

```rust
let tls = Tls::trusting(Path::new("ca.pem"))?;
let cache = Cluster::builder(
    [("local", "127.0.0.1:4433"), ("far", "cache.example.com:4433")],   // or a Dns
    move |_host, _port, name| match name {
        "local" => Tcp::new("s3cret"),
        _ => Tcp::new("s3cret").tls(tls.clone()),
    },
)
.failover(Failover { failures: NonZeroU32::new(3).unwrap(), retry: Duration::from_secs(10) })
.compress_above(4096)
.connect()
.await?;
```

```ts
const c = await cluster({
  servers: [
    { name: "local", addr: "127.0.0.1:4433" },
    { name: "far", addr: "cache.example.com:4433" },
  ],
  open: (host, port, name) =>
    tcp({ host, port, token: "s3cret", ...(name !== "local" && { tls: { ca } }) }),
  failover: { failures: 3, retryMs: 10_000 },
  compressAbove: 4096,
});
```

In Rust, `Cluster::connect(servers, token)` and `Cluster::discover(dns, token)` are short for a
builder with nothing set and that token for every server.

### Servers from DNS

Instead of a list, a cluster can be given a DNS name. It is looked up at startup and again on a
timer, and the ring is replaced when the answer changes:

```rust
// needs the `dns` feature; without `refresh` the records' TTL sets the interval, 30 s to 5 min
let cache = Cluster::discover(
    Dns::srv("_oxicache._tcp.cache.prod.svc.cluster.local").refresh(Duration::from_secs(30)),
    "s3cret",
).await?;
```

```ts
import { dns } from "@oxicache/client/dns";           // node:dns: Node and Bun, not edge runtimes

const c = await cluster({
  discover: dns({ srv: "_oxicache._tcp.cache.prod.svc.cluster.local", refreshMs: 30_000 }),
  open: (host, port) => tcp({ host, port, token: "s3cret" }),
});
```

**Use SRV records for a cluster.** They name each server's host and port, and the host, without
the port, is its name on the ring: a server that comes back on another address keeps its keys, and
clients that look up the HTTP port's records agree with those that look up the TCP port's.
`Dns::host("cache.internal", 4433)`, or `dns({ host, port })`, reads A
records (AAAA if there are none) and needs no feature, but there a server *is* its address, and one
that comes back on another gets other keys, cold. Use it for one server or a quick setup.

- `Dns::name_by(|host, port| ..)`, or `dns({ nameBy: (host, port) => .. })`, names the servers
  otherwise: it is needed if several share a host (two servers with one name are a failed lookup), or if
  other clients know them by other names.
- A server that appears joins at once (out of the ring for the failover's retry time if it does
  not answer a ping within 2 s). One that disappears leaves once it was missing from 3 scheduled
  answers in a row (`remove_after` / `removeAfter`).
- A lookup that fails or finds no server fails the startup. Later it changes nothing and is only
  logged: by the `tracing` feature in Rust, by `console.warn` or your `onError` in TypeScript.
- When failover drops a server the name is looked up at once, but no sooner than 5 s after the
  last lookup.
- Requests under way finish on the server they went to; servers that stay keep their connection.
- The TypeScript client does not see TTLs and looks up every 30 s by default. Give clients of both
  kinds the same explicit interval.
- SRV priorities and weights are ignored. SRV names, and all names in TypeScript, must be full
  ones: the search list is not applied.
- Clients look up at different moments, and one that was running keeps a server that left for a few
  answers more. So for up to a refresh interval after a server joined, and three of them after one
  left, they can disagree on who owns some keys. A delete by one can then miss a value another has just stored, and a lease does
  not hold across the two. Neither client sends a delete to both owners, so give entries a TTL
  that bounds how stale they may get.

On Kubernetes that is a StatefulSet behind a headless Service with a named port:

```yaml
apiVersion: v1
kind: Service
metadata: { name: cache, namespace: prod }
spec:
  clusterIP: None                   # headless: a record per pod
  publishNotReadyAddresses: true    # DNS says which servers exist, the clients find out which answer
  selector: { app: oxicache }
  ports: [{ name: oxicache, port: 4433 }]   # _oxicache._tcp.cache.prod.svc.cluster.local
# and in the StatefulSet: serviceName: cache
```

Without `publishNotReadyAddresses` a pod that fails its readiness probe for long enough goes from
DNS, and its keys move and turn cold.

## TLS

`OXICACHE_TLS_CERT=/path/to/server.pem` is the whole switch: the file holds the certificate chain
(leaf first) and the private key, both PEM, and its presence makes both listeners speak TLS 1.3.
Clients are not asked for a certificate; the token still authenticates them, now encrypted.

Every client takes the same two things: what to trust (a private CA's PEM, or the runtime's roots)
and the name the certificate must be issued for.

- `oxicache-cli --addr host:port --tls-ca ca.pem …`
- Rust: `Tcp::new(token).tls(Tls::trusting(ca_path)?)` in a `Cluster::builder` (`.server_name(name)`
  on the `Tls` when the certificate is not for the host connected to), or a `Tls` built from any
  `rustls::ClientConfig`.
- TypeScript: in a cluster's `open`, `tcp({ …, tls: true })` for the system roots or `tcp({ …, tls: { ca } })` for a
  private CA (`serverName` when the certificate is not for `host`); `http({ …, tls: { ca } })`
  speaks HTTPS — Bun honours the `ca`, other runtimes take a custom `fetch` or
  `NODE_EXTRA_CA_CERTS`.

`testdata/tls` holds a CA and a certificate for `localhost` / `127.0.0.1` / `::1` that the test
suites use; they are for tests only.

## Development

```sh
bun install            # installs the husky pre-commit hook
bun test               # client-ts unit + e2e tests over both transports (builds and spawns the debug server)
cargo test --workspace # wire, core, server, client-rs and cli unit + e2e tests
```

The pre-commit hook (`.husky/pre-commit`), and CI with it, runs `cargo fmt --check`,
`clippy -D warnings`, `cargo doc` with `-D warnings`, `cargo build`, `cargo test` (with all
features, then the client without them), then the TypeScript type check, `bun build`,
`biome check` and `bun test`.

Beside that, CI replays `bench/hitratio`'s twelve workloads against the engine, with fixed traces
and hash seeds, and fails if any hits less than `bench/hitratio/expected.txt` says
([how](bench/hitratio/README.md#the-check-ci-runs)).

CI also checks that the bench harnesses and fuzz targets, which are workspaces of their own,
still compile, that the crates build on the Rust version they declare (`rust-version` in
`Cargo.toml`), `cargo deny check`, and that the container image builds, serves and stops cleanly.

### Dynamic checks

Not part of the hook or CI (they need nightly, and take minutes to hours); run them after changing
`unsafe` code, atomics or the decoders. `-Zbuild-std` instruments the standard library too.

```sh
rustup toolchain install nightly --component miri,rust-src
# Miri: the wire format and the cache engine (the shard tests take hours; filter with `-- epoch::`).
# The slab never frees its regions and holds them by address only, which Miri counts as leaked.
cargo +nightly miri test -p oxicache-wire --all-features
MIRIFLAGS=-Zmiri-ignore-leaks cargo +nightly miri test -p oxicache-core --all-features --lib
# AddressSanitizer (with LeakSanitizer), then ThreadSanitizer
# (RUSTDOCFLAGS too, or the doctests stop at an ABI mismatch with the instrumented std)
export ASAN=-Zsanitizer=address TSAN=-Zsanitizer=thread
RUSTFLAGS=$ASAN RUSTDOCFLAGS=$ASAN cargo +nightly test -Zbuild-std --target x86_64-unknown-linux-gnu --workspace --all-features --no-fail-fast
RUSTFLAGS=$TSAN RUSTDOCFLAGS=$TSAN cargo +nightly test -Zbuild-std --target x86_64-unknown-linux-gnu --workspace --all-features --no-fail-fast
# Fuzzing (cargo install cargo-fuzz): the decoders, and request streams through the TCP dispatcher
cargo +nightly fuzz run wire_decode
cargo +nightly fuzz run dispatch
```

ThreadSanitizer does not model standalone fences, which the epoch collector (`crates/core/src/epoch.rs`)
and the entry refcount are built on, so it reports frees after an epoch or refcount handoff (and the
reuse of their slab chunks) as races; Miri checks those against the memory model instead. A test
binary that reports any race exits non-zero, and the CLI tests fail on the reports in the binary's
output. Under either sanitizer, tests with short real-time TTLs can fail from the slowdown, and
`snapshot_memory` fails because it measures the process's memory, the sanitizer's included.
