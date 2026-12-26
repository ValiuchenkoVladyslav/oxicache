# ADR 2: Clients use one zone at a time, and an invalidation log keeps zones and snapshots honest

- **Status:** proposed, 2026-12-26
- **Covers:** the server, both clients, the wire protocol, the Helm chart and the docs
- **Replaces:** [ADR 1](0001-server-failures.md), once accepted. Until then ADR 1 holds.

What the maintainer decided and what is only a proposal are listed apart, under
[Decided](#decided) and [To confirm](#to-confirm).

## Goal

- A client talks to one zone: its own. It uses another only when its own has failed.
- Zones are not kept in sync by clients, and servers never talk to each other.
- A server that stops or fails drops out of the ring, and the others in its zone take its keys.
- A server that is shut down properly keeps its cache, and never comes back with values that were changed
  while it was away.

## Words

| word | meaning |
|---|---|
| **home zone** | the zone a client is set up with. Each client has its own; today it is one zone for everybody |
| **owner** | the server the ring gives a key to, up or not |
| **stand-in** | the next server on the ring, which has the key while the owner is away |
| **update** | a change of what is cached because the source changed: `set`, `del` |
| **fill** | storing what was just read from the source after a miss. The source did not change |
| **the log** | a NATS JetStream stream that servers write invalidations to and read them from |

## Decided

1. No reads, copies or writes across zones. Clients leave their zone only when it has failed, and then treat
   the next one exactly as their own until they go back.
2. Within a zone, a server that is away drops out of the ring and its neighbours take the load.
3. A server saves a snapshot at every graceful shutdown. What a crash loses is lost: larger clusters and
   leases keep that small.
4. Servers write the invalidation log, not clients. It is NATS with JetStream.
5. There are two logs: a general one for updates, which every server reads, and one per zone that also has
   fills, for servers that are away.
6. A server skips the entries it wrote itself.
7. A server whose position is no longer in the log starts empty.
8. Whether a call waits for the log is up to the caller.
9. Counters and rate limits are per zone for now. Global ones are [for later](#for-later).
10. Locks are out of scope. Leases stay as they are: in the server's memory, in no snapshot and no log.

## 1. Where operations go

Every operation goes to one server: the key's owner in the client's current zone, or its stand-in.

| operation | log |
|---|---|
| `get`, `ttl`, `get` with a lease | none |
| `set` | general |
| `del`, `getdel` | general |
| `expire` | general if it shortens the TTL or the key is not there, else none |
| `persist` | none: an old copy only expires sooner |
| `set` with a lease, `set` marked as a fill | zone |
| add | zone, if it stored |
| `incr`, `decr`, rate limits | none |
| a value refused as too large | as the operation would be. The server has dropped the key already |
| a batch | each item as it would go alone |

**Why fills are not in the general log.** Zone A misses a key, reads it from the source and stores it. Zone
B's copy is still right. If that were logged for all, B would drop it, miss, fill, and so make A drop its own,
without end.

A server cannot tell a fill from an update, so the client says it: a `set` with a lease is always a fill, and
any other can be marked as one. The mark is for a refill after an `early` miss without a lease, and for when a
server has no lease left to give. A plain `set` is an update, so that forgetting the mark costs misses, not old
values.

## 2. The log

One JetStream stream per cluster, with two kinds of subject:

| subject | what is in it | read by | written |
|---|---|---|---|
| general | updates | every server of every zone | always |
| zone, one for each | fills and adds; servers that leave and come back | the servers of that zone | fills and adds only [while a server is away](#3-a-server-that-leaves-and-comes-back) |

As it is one stream, one sequence number says how far a server has read both.

**An entry** has the key and the `instance` of the server that wrote it, the random number each start makes
already. No values. A message carries many entries, to keep the rate low.

**Writing.** The server applies the operation, then puts the entry in a queue in memory that a thread of its
own publishes from. The workers never wait for the log.

**Reading.** A server deletes the key of each entry, as `DEL` does: a lease on it is cancelled too, so a slow
reader cannot put the old value back. It skips entries with its own `instance`. After a restart that number is
new, so a replay skips nothing.

**This also clears stand-ins.** When the owner is back, its old stand-ins still have what they held for it. They
read the general log like everyone, so an update removes that.

**Retention** is by age, an hour by default. It is the longest a server can be away and still use its snapshot.

### Waiting for the log

Any operation in the general log can wait until its entry is stored there:

| | waits | does not |
|---|---|---|
| returns | when the log has the entry | when the server has applied it |
| the log is down | an error; the change is made in this zone and can be repeated | succeeds; the entry is sent once the log is back |
| risk | takes longer | other zones keep the old value until its TTL ends, if the server crashes first or its queue is full |

`del` waits unless told not to, and `set` does not unless told to.

Requests on a connection are answered in order, so an answer held back would hold up all those behind it. The
server therefore answers at once, always, and the client then asks on a second connection to the same server
whether everything up to now is logged. That is one new request, `LOGGED`, and no other answer changes. Over
HTTP the response is held back instead, as requests there do not wait for each other.

### When the log is down

- Servers go on serving. Zones may differ until it is back, and a metric says so.
- Entries wait in the queue, up to a limit that counts towards the capacity. What does not fit is dropped and
  counted.
- A server that comes back to the log goes on from where it was. If that is no longer there, it has missed
  entries that nobody can name, so it empties its cache.

### Without a log

The log is optional for one server, and for one zone that accepts the limits:

- Snapshots are then for exactly one server, as today, and need `--snapshot`.
- With several servers, what a stand-in still holds can be read when the owner goes away again. Only the TTL
  clears it.
- Several zones need a log. The chart refuses them without; elsewhere it is a documented rule, as servers do not
  know of each other.

## 3. A server that leaves and comes back

### Leaving

1. It writes *away* to the zone's log, and waits until that is stored and a second more, for the others to read
   it. From then on they log their fills and adds.
2. It stops listening and finishes what has arrived. Clients that connect are refused, so they take it for down
   at once and go to the stand-ins.
3. It sends what is left in its queue, and stops reading the log.
4. It saves the snapshot, with its position in the log and the stream's identity, so that a stream made anew
   is not taken for the old one.

If *away* cannot be stored, there is no snapshot, since the others do not log what it will miss.

### Coming back

1. It checks that the log still has everything after the snapshot's position. If not, or if it is another
   stream, it starts empty. If the log cannot be reached, it waits for a while and then does the same.
2. It loads the snapshot, reads the log from that position to its end, and goes on reading from there.
3. Only now does it listen. Until then clients are refused, and the stand-ins keep serving.
4. It writes *back*. The others go on logging fills and adds for two minutes, since a client can take a while to
   notice that the owner is up and still fill the stand-in.

A server that starts empty notes the end of the log first, then does steps 3 and 4.

**Why fills are logged at all.** Say the source changes and nobody tells the cache. The stand-in's copy is
filled anew, and the owner would come back with the older one from its snapshot. The zone log makes it a miss.

**Why no list of servers is needed.** Only a server with a snapshot can bring old values back, and only one
that was shut down properly has one. So the one that needs the zone log is always able to ask for it. If it
never returns, the others stop after the retention time, when its snapshot is of no use any more. A server that
starts meanwhile finds the last *away* or *back* of each in the log.

**Why no writes to both.** The first idea was to send writes to the stand-in and the returning server alike. Two
clients that write one key to both in a different order would leave each with another value, and both would skip
the log's entries as their own. Replaying first does without that. It costs one miss for each key that was
changed or filled meanwhile.

### Crashing

There is no snapshot: loading one removes it, so an older one cannot come back either. The server starts empty.
What was in its queue is lost, see [Limits](#limits).

## 4. Clients

### Setup

Clients get the addresses by zone, in the order in which to use them, since they may not ask another zone's
servers what they are. `zone` says which is home, and is required with more than one. Picking the fastest zone
goes away, as it means talking to all of them. With DNS there is one SRV name per zone.

### In a zone

As with one zone today: refused is down at once, otherwise after some failures in a row; a ping finds out when a
server is back; keys of one that is down belong to the next on the ring.

**An operation in the general log whose answer was lost** may have been applied and not logged. The client
sends a `del` of that key to the next server on the ring, which logs it for all. That is a `del` whatever the
operation was: a `set` sent again could undo what another client wrote in between. A `del` then succeeds, and
anything else returns its error with the key gone. This takes the place of the list of missed changes.

### Changing zones

- **Leaving:** when fewer servers of the home zone are up than a minimum, 1 by default. That is "none left". A
  higher minimum keeps the last few from taking the load of all.
- **To:** the next zone in the list that has enough servers up. The client connects to it only then.
- **There:** everything is as at home. Counters and rate limits are that zone's own.
- **Back:** once half of the home zone's servers have answered for 30 s, so that the first to return does not
  get everything. If the other zone fails before that, back at once if home has the minimum.
- A lease from the zone that was left is refused in the other. The caller has the value, it is only not cached.
- With no zone left, calls fail and the source takes the load.

## 5. What goes away

- Reading from another zone on a miss, and copying what was found.
- Writing and deleting in every zone; `confirm`, `Confirm::All` and `UnconfirmedError`.
- `flush()`: nothing is left in the client to wait for.
- The list of missed changes, in both clients.
- The home zone as the first by name, and the zone that answers fastest.
- The rule that integers are not copied, and the order that is kept between writes to several zones.
- In the chart: `OnDelete` with several zones, going zone by zone, and the refusal of snapshots.

## 6. Server, chart and docs

- **Settings:** the log's address, credentials, TLS and stream name. With a log, snapshots are on, at a default
  path that can be changed.
- **Metrics:** how far behind the log it is, the queue's size, entries dropped, caches emptied for a gap, and
  whether fills are being logged. In clients, which zone is in use.
- **Chart:** a Service and an SRV name per zone. A volume for each server's snapshot. `RollingUpdate`, one server
  at a time in each zone. The readiness probe stays: it asks whether the server listens, and that now means it
  has caught up. NATS is not part of the chart.
- **README:** *What goes where*, *When something fails*, snapshots, upgrades and edge runtimes are rewritten.
  It recommends leases for every fill, and `del` over `set` after changing the source.
- **README, locks:** the example that uses add as a lock goes. Add is an ordinary key per zone, and the `del`
  that would release it reaches every zone.
- **Security:** keys are in the log in plain text for as long as it keeps them, and whoever can write to it can
  delete from the cache.

**No upgrade in place.** Clients of today write to every zone. With a log, each of those writes would delete
the others. Start a new cluster next to the old one and move the clients over.

## Limits

| what happens | what follows | until |
|---|---|---|
| A server restarts | its keys miss once at the stand-ins: a third with 3 servers, a tenth with 10. Leases limit the loads of each key, not how many keys there are | they are filled |
| A server crashes | the same, and once more when it is back, as it is empty | they are filled |
| It crashes before an entry is logged | other zones keep the old value, unless the caller waited or the client sent the `del` | the TTL |
| The log is down | updates do not reach other zones | the log is back |
| An update is made in another zone | this one has the old value for a moment | the entry is read |
| The source changes and nobody tells the cache | a stand-in can serve an older fill the next time the owner is away | the TTL |
| The source has replicas that lag | a reader can fill an old value after the invalidation | the TTL |
| Two clients disagree on who is up | counters and rate limits count in two places | both see the same |
| A client changes zones | counters and rate limits are the other zone's | it is back |
| A whole zone fails | the next one takes its load too, and needs the room | it is back |
| A client that lives for one request | finds out by itself which servers are down: at once if refused, after `silenceMs` each if silent | |

- **There has to be a source.** What is only in the cache, such as a session, is gone when a client changes
  zones.
- **`set` and `del` of a counter are updates,** so they remove the counter of that name in the other zones.
- **Every server reads every update,** so more servers do not make that less. 50 000 updates a second at 60 bytes
  are 3 MB/s to each.
- **A key must fit a NATS message.** With a log, longer ones are refused.

## Order of work

Each step has tests in both clients where it touches them, and is done when its test passes.

1. **Log, general part.** Server writes and reads it; a queue, metrics, `LOGGED`, the fill mark. *Test: a `del`
   in one zone removes the key in another and cancels its lease; a fill does not.*
2. **Snapshots with a position.** Leaving, coming back, the zone log. *Tests: a key that was updated, and one
   that was filled anew, are not back after a restart; a gap, another stream, or a log that is down start the
   server empty.*
3. **Clients.** Addresses by zone, changing zones, the `del` for lost answers; then everything under
   [What goes away](#5-what-goes-away). *Tests: no connection to another zone while home has servers; back only
   when half are up; an update whose server dies is not read as old anywhere.*
4. **Chart.** *Test: a rolling upgrade under load, with no old value read.*
5. **Docs.** README, protocol, the chart's README, and ADR 1 marked as replaced.

Before step 1, one measurement: what the log costs a server that applies 50 000 entries a second while it
serves. The server has no async runtime, so the NATS client gets its own thread.

## To confirm

These are proposals. The maintainer has not decided them.

| | proposal | instead |
|---|---|---|
| 1 | replay first and then listen, with no writes to both servers | write-only mode, as first proposed |
| 2 | servers announce *away* and *back*, and fills are logged only in between | log all fills, always |
| 3 | `del` waits for the log by default, `set` does not | neither, or both |
| 4 | leave home below 1 server; back at half of them for 30 s | other numbers |
| 5 | servers go on when the log is down | refuse updates |
| 6 | a plain `set` is an update, and fills are marked | the other way round |
| 7 | retention of an hour | as long as a repair may take |
| 8 | several zones need a log | allow it, with the TTL alone |
| 9 | no upgrade in place | a mode for old clients |

## For later

- **Global counters and rate limits,** and changing a counter in one zone only. To be brought up again once this
  is built.
- **Kafka** as another log, if someone needs it.
- **A softer return after a crash,** where an empty server's misses are looked up at the stand-in first.
