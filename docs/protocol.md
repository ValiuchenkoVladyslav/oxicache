# The oxicache wire protocol

Everything a third client needs: the frame format, the ops, the batch envelope, the
connection lifecycle, the HTTP mapping, and the two conventions the shipped clients share on
top of it (MessagePack values, the cluster ring and its zones). At the end is what servers write to the
invalidation log, which no client sees.

The reference implementation is `crates/wire` (`oxicache-wire`), shared by the server and the
Rust client; `packages/client-ts/src/wire.ts` is the same protocol in TypeScript.

## Frames

Frames go over TCP, or over the server's Unix socket if it has one (`--unix-socket`, never with
TLS). Every message, in both directions, is one frame:

```
request   := u8 op, u32 len, body[len]
response  := u8 status, u32 len, body[len]
```

The header is 5 bytes; every integer in this protocol is little-endian. Values are opaque
bytes: the server looks inside one only for `INCR`, `DECR` and `TAKE`.

Requests on a connection are answered in order and nothing else is ever sent, so a client can
pipeline freely and match responses to requests by position. There is no request id and no
server-initiated frame; a response that no request is waiting for is a desync, which the
shipped clients treat as a fatal protocol error.

Answered in order is not applied in order across keys. The server applies a run of pipelined
writes shard by shard, so another connection can see a later write to one key before an earlier
write to a key in another shard. Writes to one key, and a read after a write of that key on the
same connection, keep their order. A client that needs another reader to see `a` before `b`
waits for `a`'s answer before it sends `b`.

### Ops

| op | name | body | answers |
|---|---|---|---|
| 1 | GET | `key` | `Ok, value` \| `NotFound`, empty |
| 2 | SET | `u32 klen, key, value` | `Ok`, empty \| `TooLarge` |
| 3 | DEL | `key` | `Ok`, empty (deleted) \| `NotFound`, empty |
| 4 | AUTH | `token` | `Ok, u64 instance, u8 log, u32 nlen, name, u32 zlen, zone, version` \| `Unauthorized` |
| 5 | PING | ignored | `Ok`, empty |
| 6 | BATCH | `u32 count, count × (u8 op, u32 len, body)` | `Ok, u32 count, count × (u8 status, u32 len, body)` |
| 7 | SETEX | `u64 ttl_ms, u32 klen, key, value` | `Ok`, empty \| `TooLarge` |
| 8 | SETXF | `u64 ttl_ms, u32 early_ms, u32 klen, key, value` | `Ok`, empty \| `TooLarge` |
| 9 | GETDEL | `key` | `Ok, value` (deleted) \| `NotFound`, empty |
| 10 | LEASEGET | `u32 lease_ms, key` | `Ok, value` \| `Lease, u64 token` \| `Retry, u32 wait_ms` \| `NotFound`, empty |
| 11 | LEASESET | `u64 token, u64 ttl_ms, u32 early_ms, u32 klen, key, value` | `Ok`, empty \| `NotFound`, empty (lease gone) \| `TooLarge` |
| 12 | ADD | `u64 ttl_ms, u32 early_ms, u32 klen, key, value` | `Ok`, empty (stored) \| `Exists`, empty \| `TooLarge` |
| 13 | EXPIRE | `u64 ttl_ms, key` | `Ok`, empty \| `NotFound`, empty |
| 14 | PERSIST | `key` | `Ok`, empty \| `NotFound`, empty |
| 15 | TTL | `key` | `Ok, u64 ttl_ms` (0: no expiry) \| `NotFound`, empty |
| 16 | TAKE | `u32 count, count × (u32 capacity, u64 refill_us, u32 klen, key)` | `Ok, u64 retry_us, u32 refused_by, count × u32 remaining` \| `TooLarge` |
| 17 | INCR | `i64 delta, u64 ttl_ms, key` | `Ok, i64 sum` \| `TooLarge` |
| 18 | DECR | `i64 delta, u64 ttl_ms, key` | `Ok, i64 difference` \| `TooLarge` |

An unknown op byte is `UnknownOp`, and the connection stays open.

`GETDEL` is `DEL` that answers with the value it removed, as `GET` would have. The read and the
removal happen together under the shard's lock, so no write gets in between, and of several
clients racing to `GETDEL` one key exactly one gets its value. It counts as a DEL in the
metrics, and ignores an early refresh window as DEL does. Clients do not re-send a `GETDEL`
that may have reached a server whose connection was then lost, as for `DEL`.

### No space

A write whose entry does not fit the server is `TooLarge`, and removes the key in the same step: what it
held is what the write was to replace, and a reader is to get a miss rather than that. It cancels a lease
on the key, as any write does. So do all that would have replaced the entry: `SET`, `SETEX` and `SETXF`; a
`LEASESET` whose token is good; an `INCR` or a `DECR`; and a `TAKE`, for the key that does not fit. An `ADD`
replaces nothing, so it removes nothing, and nor does what is refused for another reason. (memcached
does the same for its `set`.)

A key has at most 65,535 bytes, so that the brokers of an [invalidation log](#the-invalidation-log) take it. A
longer one is `TooLarge`, with a log or without.

### Expiry

`SETEX` is `SET` with a time to live: its body is a SET body behind a `u64` count of
milliseconds. Once that time has passed, GET, DEL and GETDEL answer `NotFound`, whether or not the
server has reclaimed the memory yet. A TTL of 0 means
no expiry, so `SETEX` with 0 is exactly `SET`. A TTL past the latest deadline the server
can represent (about 34 years) is kept as that deadline.

A write replaces the entry whole, TTL included: a plain `SET` on a key written with `SETEX`
leaves it without one, and a `SETEX` gives it a new one. To change a TTL without rewriting the
value, use `EXPIRE` or `PERSIST` (below).

Deadlines use the server's monotonic clock, so changing the system time expires nothing, and
they are honoured to within one kernel tick (1–4 ms on common kernels). Expired entries are
evicted before live ones, though one that expired recently may not be found at once; until it is
reclaimed an entry still counts in the byte and item gauges (see Metrics).

### Early refresh

`SETXF` is `SETEX` with probabilistic early refresh (XFetch: Vattani, Chierichetti and
Lowenstein, "Optimal Probabilistic Cache Stampede Prevention", VLDB 2015). Its body is a SETEX
body with a `u32` window of `early_ms` milliseconds between the TTL and the key's length. The
window stands for XFetch's δ·β: about how long the value takes to recompute.

A GET (alone, in a batch or over HTTP) that finds such an entry `r` milliseconds before its
deadline answers `NotFound` with probability `exp(-r / early_ms)`, each GET drawing for itself.
The entry stays: the other readers still get it, and the reader that got `NotFound` is expected
to recompute the value and write it back, which replaces the entry as any write does. A key is
so refreshed a little before it expires, at a random time, and the readers of a hot key do not
all miss together when it would have. Within about 37 windows of the deadline a GET can draw
`NotFound`; further out, it never does.

The server keeps the window to within an eighth below what was asked for, and at most about
46.6 days (`15 × 2^28` ms); longer is that. A window of 0 makes `SETXF` exactly `SETEX`, and a
TTL of 0 makes it exactly `SET`. An early `NotFound` counts as a GET miss in the metrics and
reclaims nothing; DEL ignores the window. The window costs no memory: it is kept in spare bits
of the entry's header.

### Leases

`LEASEGET` and `LEASESET` are memcache's leases (Nishtala et al., "Scaling Memcache at
Facebook", NSDI 2013, section 3.2.1; memcached's meta protocol has them as its `N`, `W` and `Z`
flags). They solve two problems a plain GET/SET refill has:

- **Thundering herds.** When a hot key goes missing, every reader that misses it recomputes it
  at once. With leases, only the first one does.
- **Stale sets.** A reader that misses, reads the source, and is slow to write back can
  overwrite a newer value, or put back a value that was deleted after it read the source. With
  leases, an invalidation in between turns the write-back away.

A `LEASEGET` is a `GET` (it answers a live entry `Ok, value` the same way) that, on a miss, asks
for a lease of `lease_ms` milliseconds on the key:

- No lease is out: the reader gets one, answered `Lease` with a `u64` token (never 0). It is
  expected to compute the value and store it with `LEASESET` and that token.
- Another reader holds the lease: answered `Retry` with a `u32` number of milliseconds to wait
  before asking again. The server never holds a request back waiting for the value: requests
  on a connection are answered in order, so a held answer would hold up every request behind
  it. The wait is how long the lease has been out so far, at least 1 ms and at most what is
  left of it, so the waits of a reader that keeps asking roughly double, as a backoff's would.
- No lease can be granted: answered `NotFound`, a plain miss. This happens when the leases out
  on the key's shard already take up a 64th of its memory budget (at least 64 KiB), or, very
  rarely, when another key with the same 64-bit hash holds one. The reader then refills with a
  plain write, as after a `GET`.

A lease lasts `lease_ms`, clamped to between 1 ms and an hour (0 is 1 ms). Choose it longer than
the value takes to compute. A holder that never writes back (it crashed, or its computation
failed) leaves the other readers waiting until the lease runs out; the next reader then wins a
new lease.

`LEASESET` is `SETXF` (a TTL of 0 is no expiry, a window of 0 no early refresh) behind the
token. It stores the value, answered `Ok`, only if the token names the lease out on the key, and
it takes that lease back. Otherwise it stores nothing and answers `NotFound`. That happens when:

- a `SET`, `SETEX`, `SETXF`, `DEL` or `GETDEL` of the key, or an `ADD` that stored, cancelled the lease. A `DEL` of a key
  that is absent cancels it too, which is the point: the invalidation that follows a write to
  the source cancels the refill computed from the old data;
- the lease ran out;
- the token was already used;
- the token came from before a server restart.

A `LEASESET` refused as `TooLarge` takes the lease back too, since no refill is coming, and removes the
key (see No space). Without the lease it is `NotFound`, however large the value. Evicting
the key or letting it expire does not cancel its lease.

`LEASEGET` also works with early refresh. When it finds an entry written with an early refresh
window (`SETXF` or `LEASESET` with `early_ms`) and the reader draws an early miss, that reader
wins a lease as on a miss. While that lease is out, the other readers that draw a miss get the
entry instead of `Retry`, so exactly one reader refreshes the key and the rest keep reading it.

Leases live in server memory beside the shard that owns the key, and are not replicated. A
client that loses its connection after sending a `LEASEGET` must not re-send it: if the first
copy won the lease, the second would wait that lease out. A `LEASEGET` hit and miss count as a
GET hit and miss in the metrics. A `LEASESET` refused for its token counts as nothing, and one
refused as too large counts in `oxicache_set_too_large_total`.

### Add

`ADD` stores a value only if the key is not cached: memcached's `add`, Redis's `SET NX`. Its
body is a `SETXF` body (a TTL of 0 is no expiry, a window of 0 no early refresh). If the key has
no live entry it stores the value as `SETXF` would and answers `Ok`; if it has one, it stores
nothing, changes nothing, and answers `Exists`. The look and the store happen together under the
shard's lock, so no write gets in between, and of several clients racing to `ADD` one key exactly
one is answered `Ok`. That makes it the primitive for locks (`ADD lock:x` with a TTL, so that a
holder that dies frees it; `DEL` to release it) and for deduplication (`ADD seen:<id>`: only the
first sighting stores).

- An entry whose TTL has run out is absent, whether or not the server has reclaimed it yet. An
  entry inside its early refresh window is live: the draw that makes a GET miss it early is a
  reader's, not a writer's.
- An `ADD` that stores is a write like any other: it cancels a lease out on the key (see
  Leases). One answered `Exists` cancels nothing.
- A value that could never fit is `TooLarge`, whether or not the key is cached, and one that is
  stays. It counts in
  `oxicache_set_too_large_total`; an `ADD` that stores or is refused for `Exists` counts in no
  metric.
- Eviction can remove a key at any time, and with it a lock. A lock in a cache is advisory: hold
  it no longer than its TTL, and do not rely on it where losing it early would do harm.

Clients do not re-send an `ADD` that may have reached a server whose connection was then lost:
a second copy would find the first one's value and answer `Exists`.

### Changing a TTL

`EXPIRE`, `PERSIST` and `TTL` are memcached's `touch` (or `gat`, or `mg <key> T<ttl>`) and
`mg <key> t`, on a key that is already cached:

- `EXPIRE` gives the key's entry a TTL of `ttl_ms` from now, replacing any it had. A TTL of 0 is
  no expiry, as in `SETEX`, so `EXPIRE` with 0 is `PERSIST`. A TTL beyond what the server can
  represent is kept as the latest deadline it can.
- `PERSIST` takes the TTL off.
- `TTL` answers the milliseconds the entry has left as a `u64`, or 0 if it has no TTL. A live
  entry always has at least 1 left, so 0 is never a time.

All three answer `NotFound` for a key with no live entry: one never written, deleted, evicted, or
past its deadline, whether or not the server has reclaimed it yet. An expired entry stays expired:
`EXPIRE` cannot bring it back.

Only the expiry changes, in place, under the shard's lock. As in memcached, nothing else does:

- The value, and the entry's place in the eviction queues: a TTL change is not a read, so it
  does not keep a key from eviction, and it counts as no GET hit or miss.
- The early refresh window a `SETXF` gave the entry. It applies to whatever TTL the entry has: it
  draws nothing while the entry has none, and applies again once `EXPIRE` gives it one.
- A lease out on the key (see Leases). memcached's `touch` leaves an item's win token alone in
  the same way; only a write or a delete cancels a lease.

Clients re-send a `TTL` that may have reached a server whose connection was then lost, as they
do a `GET` and a `BATCH` of nothing but these two, but not an `EXPIRE` or a `PERSIST`.

### Counters

`INCR` adds `delta`, a signed 64-bit integer, to the integer a key holds and answers the sum. `DECR`
subtracts it and answers the difference. A key with no live entry counts as 0, and neither stops
at 0.

A counter is an ordinary value: a MessagePack integer in any of its forms, which is what the shipped
clients store for one. So a `GET` reads it, a `SET` of an integer starts it, and nothing
is kept beside it. The server writes the shortest form.

- `ttl_ms` (0 for no expiry) is given only to the entry made for a missing key. One that is there
  keeps its deadline and its early refresh window. So a counter with a TTL counts for that long from
  its first change, and then starts over.
- A value that is anything else is `BadRequest` and left as it was: a float, a string, a compressed
  value, a rate limit bucket, an integer past `i64`. So is a result past `i64`.
- The read and the write happen together under the shard's lock, so of several clients changing one
  key none's change is lost. Both are writes of the key: they cancel a lease on it, and count as no
  GET hit or miss.
- Eviction can remove a counter at any time, and the next change then starts from 0. Do not count in
  a cache what must be exact.

In a batch with no room left in its reply for the result, the item is `TooLarge` and changes nothing.
Clients do not re-send either op if it may have reached a server whose connection was then lost: it
would count twice.

### Rate limits

`TAKE` takes one token from each of `count` token buckets, 1 to 16, or from none of them if any is
empty. Each bucket is its key, its `capacity` in tokens and the microseconds it takes to get one
back:

- `retry_us` is 0 if the tokens were taken. Otherwise it is how long until every bucket has one, and
  `refused_by` the place, from 0, of the bucket that takes longest (the first of equals). `refused_by`
  is 0 when nothing was refused.
- `remaining` is the whole tokens each bucket has left, in the order asked, after the take if there
  was one.

Both are status `Ok`: a refusal is an answer. `BadRequest` is for a count out of range, a capacity or
a refill of 0, a bucket that would take more than some 17 years to fill, a key named
twice, and a key that holds something other than a bucket, which is left as it was.

The algorithm is GCRA, which needs one number: when the bucket will be full. That is the entry's
deadline, so a bucket is an entry of a few bytes that expires when it is full, and one that is
missing is full. The capacity and the refill are not kept: each call goes by those it brings. Its
value is private to the server (a MessagePack extension of type 1, with what the deadline's
milliseconds leave out).

The look and the take are one step for all the buckets, across shards too: of clients racing for a
last token exactly one gets it. A take is a write of its keys, so it cancels a lease on them. A
refused one changes nothing, but counts towards keeping the buckets cached as a `GET` hit does.
Neither counts as a hit or a miss. `DEL` makes a bucket full, `TTL` says how long until it is, and
`PERSIST` and `EXPIRE` set how full it is, which is seldom of use. Eviction makes a bucket full.

All of a `TAKE`'s keys are asked of the server it is sent to. With several servers a client has to
choose one for all of them; the shipped clients send a single bucket to its key's server, and several to
the server of a route the caller names, refusing to send them without one if any zone has several servers.

`TAKE` is not allowed in a batch. Clients do not re-send one that may have reached a server whose
connection was then lost.

`AUTH` sent by a connection that is already authenticated is a no-op that answers as the first did. `PING`'s
body is ignored rather than validated, so a later client can attach something to it.

### Statuses

| status | name | meaning |
|---|---|---|
| 0 | Ok | the op's answer; the body is what the op returns |
| 1 | BadRequest | the body did not parse, or is a `TAKE`, an `INCR` or a `DECR` that cannot be served |
| 2 | UnknownOp | no such op byte (or not one a batch allows) |
| 3 | TooLarge | the entry does not fit (see No space), or its value would take the response (or a batch's reply) past the limit |
| 4 | Unauthorized | wrong or missing token |
| 5 | NotFound | the key is not cached |
| 6 | Lease | a `LEASEGET` missed and won the lease; the body is its `u64` token |
| 7 | Retry | a `LEASEGET` missed while another reader holds the lease; the body is a `u32` wait in ms |
| 8 | Exists | an `ADD` found the key cached and stored nothing; the body is empty |

Statuses 1–4 carry a UTF-8 message as their body, for humans and logs; its wording is not part
of the protocol. `NotFound` is an answer, not an error: a client reports it as
`None`/`null` for a GET, a GETDEL or a TTL and `false` for a DEL, an EXPIRE or a PERSIST, never
as a failure. `Lease` and
`Retry` are answers too, given only to a `LEASEGET`, and so is `Exists`, given only to an `ADD`
(reported as `false`). A status byte above 8 is a desync.

## Batches

A `BATCH` body is a count followed by that many nested frames, each one a complete request in
the same `u8 op, u32 len, body` shape. Only GET, SET, SETEX, SETXF, ADD, DEL, GETDEL, LEASEGET,
LEASESET, EXPIRE, PERSIST, TTL, INCR and DECR are allowed as items — a nested AUTH, PING, BATCH or TAKE is answered
`UnknownOp` for that item alone.

The response is a `count`, then one nested response frame per item, in the order the items were
sent. Each item is answered exactly as the same op would be on its own, so a refused item (a
value that does not fit, a body that does not parse) gets its own status and its neighbours
still go through. Items apply in order for each key: a GET after a SET of the same key in one
batch sees the write. Across keys a batch is not atomic, and other connections can see its writes
land shard by shard, out of item order.

The envelope is validated as a whole before anything runs: a truncated item, trailing bytes
after the last one, or a count above `MAX_ITEMS` is `BadRequest` for the entire frame and no
item is applied.

The reply never exceeds the response limit (`MAX_RESPONSE`, 64 MiB). Every item is answered, and
room for a header is kept for each item still to come; a GET or GETDEL whose value would not fit
in what is left is answered `TooLarge` on its own, and its neighbours go through as usual. A GETDEL
refused that way leaves its key in place, so a batch never removes a value it cannot return. A
refusal's message is left out (the status alone) when even that does not fit.

The server serves runs of the same op together (one lookup pass with prefetching for GETs, one
epoch pin for a run of writes, SET, SETEX and SETXF items mixed; a run of DELs takes each shard's
lock once, and a run of GETDELs once for keys next to each other in the same shard, since it is
answered strictly in order). Pipelined frames get the same treatment: a run of SETs, of DELs or of
GETDELs sent back to back is served as one, and a pipelined run of GETDELs stops, with the rest
left for later, where the queued output reaches the bound that single frames would stop at. That is an implementation detail,
not a requirement on the client, but it makes a batch of GETs cheaper on the server than the
same GETs pipelined as individual frames.

## Authentication and the connection lifecycle

The server requires a token of 1 to 4096 bytes (`MAX_AUTH_FRAME`). `AUTH` must be the **first**
frame on every connection; anything else — `PING` included — is answered `Unauthorized` and the connection is closed
immediately after that reply is flushed. A wrong token is answered the same way: one attempt per
connection. The token is compared in constant time (the length check does short-circuit; a
token's length is not secret).

The answer to a right token says who the server is:

```
identity := u64 instance, u8 log, u32 nlen, name[nlen], u32 zlen, zone[zlen], version (the rest)
```

- `name` and `zone` are what the server was started with, each 1 to 255 ASCII letters, digits and
  `. _ - : /`. They place its keys: see The cluster ring and Zones.
- `instance` is a random number made at each start. The same name with the same instance is one
  server reached at two addresses; with another instance it is another server, or one that restarted.
- `log` is 1 if the server has an invalidation log and 0 if not. It decides where a client makes up for an
  update whose answer was lost, and whether the server can be in a cluster of several zones: see Zones.
- `version` is the server's, for people to read.

The shipped clients refuse a server that does not say, since they could not tell which keys it has.

Before `AUTH` succeeds, two limits apply that do not apply afterwards:

- frames are capped at `MAX_AUTH_FRAME` (4 KiB) instead of `MAX_FRAME`, so an unauthenticated
  peer cannot make the server buffer much. A larger frame is `TooLarge` and the connection
  closes.
- the connection has `AUTH_TIMEOUT` (30 s) from accept to a successful `AUTH`, TLS handshake
  included. This cap is fixed because the idle timeout, which an unauthenticated peer could keep
  resetting with partial input, starts only after authentication.

After that, a connection that sends nothing for `OXICACHE_IDLE_TIMEOUT` (default 300 s) is
closed. Clients keep a quiet connection open by sending `PING` after `KEEPALIVE` (100 s) without
a write — a third of the server's default, so two lost heartbeats still leave the connection
open.

A request of more than 4 MiB is received into memory of its own, over HTTP too. If the kernel
refuses that, the server closes the connection without an answer and serves all others as before.
Nothing of the request is applied. Of those pipelined before it the client knows as much as after
any lost connection: only what was answered. The value of a `SET`, `SETEX` or `SETXF` over TCP is
not received that way, but straight to where the cache keeps it.

There is no unauthenticated mode and no way to drop authentication once made. Without TLS the
token travels in clear text; see the README's TLS section.

### Limits

| constant | value | what it bounds |
|---|---|---|
| `HEADER_LEN` | 5 | tag byte plus `u32` length |
| `MAX_FRAME` | 64 MiB | largest request body accepted from an authenticated peer |
| `MAX_RESPONSE` | 64 MiB | largest response body produced; matches what the clients accept |
| `MAX_ITEMS` | 65 536 | items in one batch |
| `MAX_AUTH_FRAME` | 4 KiB | largest frame accepted before `AUTH` |
| `AUTH_TIMEOUT` | 30 s | accept to successful `AUTH`, handshake included |
| `KEEPALIVE` | 100 s | how long a client waits without a write before it pings |

A small request can name a large value, and a batch can name it many times, so the response is
bounded on its own: a value larger than `MAX_RESPONSE` is `TooLarge`, never truncated.

## HTTP

With `OXICACHE_HTTP_ADDR` set, the server also serves the same protocol over HTTP/1.1, one
request per HTTP exchange, with the same binary bodies (nothing is JSON). The op is the path,
request and response bodies are the frame bodies, and the frame status becomes the HTTP status.

```
POST /get    body: key                  -> 200, body: value | 404, empty
POST /set    body: u32 klen, key, value -> 200, empty
POST /setex  body: u64 ttl_ms, u32 klen, key, value -> 200, empty
POST /setxf  body: u64 ttl_ms, u32 early_ms, u32 klen, key, value -> 200, empty
POST /del    body: key                  -> 200, empty (deleted) | 404, empty
POST /getdel body: key                  -> 200, body: value (deleted) | 404, empty
POST /leaseget body: u32 lease_ms, key  -> 200, body: value | 202, body: u64 token
                                           | 409, body: u32 wait_ms | 404, empty
POST /leaseset body: u64 token, u64 ttl_ms, u32 early_ms, u32 klen, key, value
                                        -> 200, empty | 404, empty (lease gone)
POST /add    body: u64 ttl_ms, u32 early_ms, u32 klen, key, value
                                        -> 200, empty (stored) | 412, empty (exists)
POST /expire body: u64 ttl_ms, key      -> 200, empty | 404, empty
POST /persist body: key                 -> 200, empty | 404, empty
POST /ttl    body: key                  -> 200, body: u64 ttl_ms (0: no expiry) | 404, empty
POST /take   body: u32 count, count × (u32 capacity, u64 refill_us, u32 klen, key)
                                        -> 200, body: u64 retry_us, u32 refused_by, count × u32 remaining
POST /incr   body: i64 delta, u64 ttl_ms, key -> 200, body: i64 sum
POST /decr   body: i64 delta, u64 ttl_ms, key -> 200, body: i64 difference
POST /batch  body: items                -> 200, body: replies
POST /ping                              -> 200, empty
GET  /health                            -> 200, no body; never needs a token; HEAD too
GET  /metrics                           -> 200, body: Prometheus text metrics
GET  /hotkeys                           -> 200, body: the hottest keys, as text
```

| frame status | HTTP status |
|---|---|
| Ok | 200 |
| BadRequest | 400 |
| Unauthorized | 401 |
| NotFound | 404 |
| Lease | 202 |
| Retry | 409 |
| Exists | 412 |
| TooLarge | 413 |

An unknown path is 404 with a message (a missing key is 404 with no body), and the wrong method
on a known path is 405. No content type is
declared on either side but for `/metrics`; neither reads one.

There is no `AUTH` op here. Every request except `/health` carries `Authorization: Bearer
<token>`, checked the same way per request. A header cannot carry every token that `AUTH` can: a
server with an HTTP listener does not start with one that has control characters other than tabs, or
a space at either end. Every response sent before the token has been
verified — `/health`, 401, 404, 405 — carries `Connection: close`, so an unauthenticated peer
never gets to keep a connection alive. Otherwise keep-alive is on, and pipelined requests are
answered in order. The idle timeout bounds the wait for each request head (counted from the
previous response), each read of a body and each write of responses; until a request has been
authenticated, the TLS handshake and the first request are also held to the 30 s cap TCP
applies to `AUTH`. Before closing, the server reads and drops what the client still sends for
up to 5 s, so a client still sending a body it was refused gets the 401 or 413 rather than a
reset. (Not where it had no memory for the body: there is no response then.) A 401 carries
`WWW-Authenticate: Bearer` and a 405 `Allow`; a HEAD request, refusals included, gets the headers
without the body.

Every response, refusals and `/health` included, says who the server is, as the answer to `AUTH` does
over TCP. `instance` is written in 16 hexadecimal digits:

```
oxicache-server: name=cache-0; zone=a; instance=5f1c09b2e44d7a10; log=1
```

A client over HTTP is given names and zones with the addresses, because it may live for one request
only, and checks each response against them. When another server answered, the request has been
applied there. The shipped client stops using the address, and takes the answer only if that server is
the one to ask for the key by then: to ask it again would count twice.

Routing uses the path before the query; an absolute-form target (`http://host/path`) is routed
by its path. HTTP/1.1 requests must carry exactly one `Host` (400 otherwise). `Expect: 100-continue` is
honoured on HTTP/1.1. A request body is framed by `Content-Length` or plain
`Transfer-Encoding: chunked`; any other transfer coding is refused with 501, and a request with
both, with conflicting lengths, or with control characters in a chunk line or trailer with
400. An HTTP/1.0 request that uses chunked framing is answered and the connection closed.
`Connection: close` wins over `keep-alive`. As RFC 9112 allows, a bare LF ends a line in the request head
(as in hyper and nginx); in chunk lines and trailers it is refused. Heads are limited to 16 KiB and 100 headers (431).
Responses carry no `Date` header.

Request bodies over the limit are refused by the announced `Content-Length` before anything is
read, and by the actual length while reading, so a chunked body is bounded too. Both listeners
serve one cache. There is no CORS handling; put a reverse proxy in front for that. With `OXICACHE_TLS_CERT` the listener is `https://`.

### Metrics

`GET /metrics` is authenticated and answers in the Prometheus text exposition format, under its
content type (`text/plain; version=0.0.4`), without which Prometheus 3 takes no answer. Only the
HTTP listener serves it, so a TCP-only deployment sets `OXICACHE_HTTP_ADDR` (on localhost or a
private interface, say) to be scrapeable.

| metric | type | meaning |
|---|---|---|
| `oxicache_get_hits_total` | counter | GET requests answered with a value |
| `oxicache_get_misses_total` | counter | GET requests answered not found |
| `oxicache_del_hits_total` | counter | DEL and GETDEL requests that removed an entry |
| `oxicache_del_misses_total` | counter | DEL and GETDEL requests answered not found |
| `oxicache_evictions_total` | counter | live entries evicted to make room; deletes, replacements and expiries do not count, so sustained growth means the capacity is short |
| `oxicache_expired_total` | counter | entries reclaimed because their TTL ran out |
| `oxicache_set_too_large_total` | counter | SET requests refused because the entry exceeds the per-shard capacity |
| `oxicache_auth_failures_total` | counter | requests refused for a wrong or missing token |
| `oxicache_accept_waits_total` | counter | accepts that had to wait for a free connection slot |
| `oxicache_used_bytes` | gauge | bytes held by cached entries, bookkeeping included |
| `oxicache_capacity_bytes` | gauge | configured memory budget |
| `oxicache_items` | gauge | entries currently cached |
| `oxicache_slab_mapped_bytes` | gauge | slab memory that is resident: chunks and the pool |
| `oxicache_slab_pool_bytes` | gauge | resident slab memory free for chunks of any size class |
| `oxicache_slab_free_bytes` | gauge | free slab chunks that only their own size class can take |
| `oxicache_slab_evacuating_spans` | gauge | slab spans whose entries are being moved out so their memory can be reused |
| `oxicache_slab_moved_bytes_total` | counter | slab chunks that entries were moved into, in bytes |
| `oxicache_large_bytes` | gauge | pages held by entries too large for the slab |
| `oxicache_open_connections` | gauge | connections open, of all listeners together |
| `oxicache_max_connections` | gauge | cap on open connections: `--max-conns`, or fewer if the limit on open files is too low for that |
| `oxicache_snapshot_up` | gauge | only with `--snapshot`: 1 if it is in use, 0 if its directory could not be used, so that the server started empty and will not save its cache |
| `oxicache_uptime_seconds` | gauge | seconds since the server started |
| `oxicache_build_info{version="…"}` | gauge | always 1; the version is the label |

A server with an invalidation log has these too:

| metric | type | meaning |
|---|---|---|
| `oxicache_log_up` | gauge | 1 while the log is connected and read |
| `oxicache_log_behind_seconds{log="…"}` | gauge | how long ago the server is known to have read all of the `general` or the `zone` log |
| `oxicache_log_queued` | gauge | keys not written to the log yet |
| `oxicache_log_dropped_total` | counter | keys that found the queue full, so that other servers may keep an old value until its TTL ends |
| `oxicache_log_sent_total` | counter | keys written to the log |
| `oxicache_log_read_total` | counter | keys of other servers read from the log |
| `oxicache_log_removed_total` | counter | cached entries removed because of what was read |
| `oxicache_log_cleared_total` | counter | times the cache was emptied because log entries expired unread |
| `oxicache_log_foreign_total` | counter | messages ignored because another version wrote them |
| `oxicache_log_logs_fills` | gauge | 1 while fills are logged, as a server of the zone is away or, without a connection to the log, may be |

Expired entries count in the byte and item gauges until they are reclaimed. Hits, misses,
evictions, expiries and the byte/item gauges are summed over the shards when rendered; each item
in a batch counts individually.

### Hot keys

`GET /hotkeys`, authenticated and on the HTTP listener only like `/metrics`, names the keys that
got the most requests over both listeners in the last one to two minutes: up to 20 lines, hottest
first, of tab-separated columns, after two lines starting with `#`.

```text
# 41873 samples over 97 s, about 884102 requests/s
# share_percent	requests_per_second	samples	key_bytes	key
12.31	108832	5160	6	page:/
```

- Every request that names a key counts, whatever its op and answer, and so does each item of a
  BATCH and each bucket of a TAKE.
- It is an estimate from a sample: about one receive in 128, for each of which one of its
  requests, picked at random, stands for all. Shares and rates are what a key was counted for at
  least. How far to trust a line is in `samples`: its error is about 1 / sqrt(samples), more when
  requests come in batches of very different sizes. A key with fewer than 4 samples is left out,
  so a server with little traffic reports nothing.
- Any key with more than 1/256 of the sampled requests in a minute is found.
- Bytes of a key other than printable ASCII, and backslashes and quotes, are escaped as in a Rust
  byte string (`\xff`, `\t`). Keys over 256 bytes are cut there and end in `...`; `key_bytes` is the
  whole length.

## Value encoding

This is a convention between clients, not protocol; both shipped clients follow it, which lets
a Rust client read a value a TypeScript client wrote:

- values are **plain MessagePack**, no custom framing around them, unless compressed;
- a value starting with `0xc1`, the one byte MessagePack never uses, is LZ4-compressed:
  `u8 0xc1, u32 len, LZ4 block`, `len` being the length of the MessagePack the block holds, at most
  64 MiB. The first byte alone says so, and a client writes such values only if it is given a
  threshold, but reads them always. The TypeScript client over HTTP cannot decompress: it logs an
  error and takes the value for a miss, but fails a `GETDEL`, which has deleted it;
- Rust encodes with `rmp-serde` in named mode (`write_named`), so structs are maps keyed by
  field name rather than positional arrays. A `Vec<u8>` is a MessagePack array; wrap it in
  `serde_bytes` for a `bin`;
- TypeScript encodes with `@msgpack/msgpack`. A property that is `undefined` is left out, as by JSON.
  A `bigint` within 64 bits that is not a safe integer is written as msgpack's own int64/uint64,
  which `rmp-serde` reads as `i64`/`u64`. Any other `bigint` (a safe integer, or one past 64 bits)
  goes through **extension type 0** holding the number's decimal string, so it comes back as a
  `bigint`. On decode, an int64/uint64 is a `number` when it is a safe integer and an exact `bigint`
  otherwise, never a rounded number.

Keys are raw bytes on the wire; the clients accept a string (encoded UTF-8) or a byte array.

## The cluster ring

A cluster is entirely client-side. In each of its zones (below) a key belongs to exactly one server,
by a ring of the servers of that zone alone. Every client of one cluster has to agree on the mapping,
so the recipe is fixed:

- a hash is **MurmurHash3's 32-bit x86 variant with seed 0** (matched against Murmur3's published
  test vectors, so it is anchored to the real function);
- each server puts **512 points** on the ring, at `hash("<name>#<i>")` for `i` in `0..512`, where
  `<name>` is what the server says it is called and `<i>` is written in decimal. Ketama uses 160; over
  3 to 16 servers and 100 000 keys, 160 leaves one server up to 16 % off its fair share while 512
  keeps every server within 9 %, for a ring that is still only 4 KiB per server;
- points are sorted by hash, and of two points with the same hash only the one whose server name
  sorts first (by bytes) survives, so the ring does not depend on the order the servers were
  listed in;
- a key belongs to the first point at or after `hash(key)`, wrapping round the end: that server is its
  **owner**. While the owner is down, the key goes on to the next point clockwise whose server is up, the
  **stand-in**.

The **name** is the ring identity, hashed as it is, without any normalisation. It comes from the
server, so clients may reach one at different addresses, such as its TCP and its HTTP port, or a
changed one, and still agree. Addresses that come from DNS say nothing about names.

Two servers of one zone that say the same name with different instances cannot both be used, because clients
could not agree on which has its keys. The shipped clients ask both again, as one of them may be what
is left of a server that moved. If both answer they refuse both and log the addresses. In different zones the
same name is no trouble: each has a ring of its own.

`testdata/ring.tsv` pins both implementations to the same answers; a third client can use it as
its own fixture. Regenerate it with `UPDATE_RING_FIXTURE=1 cargo test -p oxicache-client`.

## Zones

Every zone is a cache for all keys, spread over the servers of that zone. Servers never talk to each
other, and a client talks to one zone at a time: it sends every op to the key's server there, and none
to another zone. What keeps the zones alike is the invalidation log (below), which the servers write and
read. Without one there can be only one zone. [How clusters and zones work](clusters.md) has the reasons and
the tradeoffs; here is what a client has to do.

### Which zone

A client is given the zones by name, each with its servers, in the order it is to turn to them. One of them
is its **home**. In the shipped clients that is the one it is told, or else the one in `OXICACHE_ZONE` if it
is listed, or else the first.

- A zone is **up** while at least one of its servers is, or as many as the client is told.
- While its current zone is up a client stays there, unless that is not home and home can be used again.
- When its current zone goes down it tries home first and then the others in order, until one is up. A zone
  it has used before counts like any other. It does this each time its current zone goes down.
- If none is up, calls fail, and it asks all of them again every 15 s.
- From another zone it pings home every 15 s, and returns once half of the servers there have been up for
  30 s. The first server that is back would otherwise get the load of them all.
- Calls made while the client looks for a zone wait for the outcome.

In any zone the client does the same as at home. Data that is only in the cache stays behind.

A server that says it is in another zone than it is listed for is not used, and one without a log is not
used in a cluster of several zones. If the client was given no name for its only zone, it is that of its servers, and
they have to agree on it when the client starts.

### Which servers are up

- A refused connection is enough to take a server for down, other failures take two in a row.
- One that is down gets no requests. It is sent a `PING` every 15 s, and is used again once it answers.
- One that refuses the token, or answers with something else than this protocol, is down for this client.

A client that starts goes without a server that refuses it, or that is in another zone, only if enough others
of the zone are up and all servers that answered have `log` = 1. A client with another token may go on using that
server, and without a log an old value would stay there for it. Else it tries the next zone. If there is
none, the refusal is the error, rather than that others are down.

### Lost answers

A server may have made an update whose answer never came, and may have gone before it wrote that to the log.
Then other servers keep the old value. So when the answer to a `SET`, `SETEX`, `SETXF`, `DEL`, `GETDEL` or
`EXPIRE` is lost, or the request could not be delivered at all, the client sends a `DEL` for the key to the
next server, which writes it to the log. To send the `SET` again could overwrite a newer value of another
client.

- With `log` = 1, any server that has one too will do: the client takes the next one clockwise that is up, or
  one of the zone it turns to if none is left in this one. Only if there is no other does it ask the same one
  again.
- With `log` = 0, only the server itself has what it may have stored, so the client asks that one again if it
  is still up.
- The caller of a `DEL` gets the answer to the second one. Every other caller gets the error, although the
  key is gone.
- If no server answers, the key is not deleted, and every caller gets the error. It is for them to try again.
- The items of a `BATCH` go to the servers of their keys, and all this is so for each item that one of them
  did not answer. The shipped clients give such an item the error, and the others their answers. The call
  fails if no server answered its share, or if one sent something else than a reply to each item.
- `INCR`, `DECR`, `TAKE`, `ADD`, `LEASESET` and `PERSIST` are not made up for: they do not make other
  copies wrong.

### What the zones have in common

- **Counters, rate limits and locks** (`INCR`, `DECR`, `TAKE`, `ADD`) are each zone's own: a limit applies
  in each of them separately, and a lock taken in one is free in the others. A `SET` or `DEL` of such a key
  removes it in all zones.
- **Leases** are each zone's own too, so of the clients in several zones that miss, one in each reads the
  source.
- **Fills and updates.** What was read from the source after a miss is stored with a `LEASESET`, which other
  zones are not told of. A plain `SET` says that the data has changed, and removes the key in all other
  zones: a client that fills its misses that way has the zones delete each other's copies.

## Writing a client

1. Connect, send `AUTH` with the token, and expect `Ok` — within 30 s of the connection being
   accepted, in a frame no larger than 4 KiB. The answer has the server's name and zone, which place
   its keys.
2. Write request frames as fast as you like; read responses in order and match them to requests
   by position.
3. Treat `NotFound` as an answer. Treat statuses 1–4 as this call's own failure, and keep the
   connection: it is still usable.
4. Treat an unknown status byte, or a response with no request waiting, as fatal — close the
   connection rather than guess. Connect again for the next request, as after any loss, and wait
   longer after each attempt that failed, one with a refused token included: the shipped clients
   from 100 ms to 5 s.
5. Send `PING` after 100 s without a write, or set `OXICACHE_IDLE_TIMEOUT` high enough that you
   do not have to.
6. Batch what you can: a batch of GETs costs the server less than the same GETs sent as
   individual frames.
7. Refuse to send more than `MAX_ITEMS` items or a body over `MAX_FRAME`, so the server never has
   to.
8. Never re-send a `LEASEGET`, an `ADD`, a `GETDEL`, an `INCR`, a `DECR` or a `TAKE` that may have
   reached a server whose connection was then lost (see Leases, Add, Counters and Rate limits), nor a
   `BATCH` with one of them. The shipped clients re-send a `GET`, a `TTL` and a `BATCH` of nothing but
   these, once, but not over HTTP.
9. Send a TTL as whole milliseconds rounded up, at least 1 for any TTL the caller gave — even
   0 — because on the wire 0 means the entry never expires. The shipped clients do.
10. Give up a connection that brings nothing for some seconds while requests wait on it, and do not
    send them again to the same server. A machine that lost its power or its network does not hang
    up. The shipped clients take 5 s, and more for a large request. Have the system forget what it
    has not delivered (`SO_LINGER` of 0) before you close it: it goes on trying for minutes, and a
    write that failed would come after those made since.
11. Do not try a server that is down with requests: one that hangs stalls each of them. `PING` it.
12. When the answer to an update is lost, send a `DEL` for its key to the next server (see Lost answers).

## The invalidation log

Servers with `--log` write to it what other copies are wrong about, and read what the others wrote. It is
between servers of one version: nothing here is kept stable, and clients have no part in it.

| log | named | has | read by |
|---|---|---|---|
| general | `<prefix>-general` | `SET`, `SETEX`, `SETXF`, `DEL`, `GETDEL`, also of a key that was not there and also refused as `TooLarge`; an `EXPIRE` with a TTL that is shorter or finds no key | every server |
| zone | `<prefix>-zone-<zone>` | while a server of the zone is away, or may be as the log is not connected: a `LEASESET` or an `ADD` that stored | the servers of the zone |
| state | `<prefix>-state-<zone>` | of each server, whether it is back or, if it is to return with its cache, away | the servers of the zone |

In a zone's name every character but letters, digits and `-` is written as `_` and two hexadecimal digits.
An entry is kept for an hour and goes by its age alone.

Every integer is little-endian:

```
stamp := u8 version (3), u64 writer
entry := stamp, count × (u16 len, key[len])        (general, zone)
       | stamp, u8 1, u64 snapshot                 (state: away)
       | stamp, u8 2                               (state: back)
```

`writer` is the **rapidhash v3**, with seed 0, of the server's zone and name with a space between them: a server
skips its own entries, and no other's. `snapshot` is a random number that the snapshot the server leaves is
kept with. When it returns, it loads the one it finds only if the last it said is "away" with that number.

- **NATS JetStream**: a stream for each log. An entry is a message with up to 8192 keys and 256 KiB of them, on
  `<prefix>.log.general`, `<prefix>.log.zone.<zone>` or `<prefix>.log.state.<zone>.<writer>`. The stream
  republishes it on the same subject with `live` in place of `log`, which is what servers subscribe to; what
  they miss they get from the stream.
- **Kafka**: a topic with one partition for each log. An entry is a record of one key. The record's key and
  its value together are the entry, divided so that compaction keeps the newest record of each writer and
  key, or of each writer in the state log.
