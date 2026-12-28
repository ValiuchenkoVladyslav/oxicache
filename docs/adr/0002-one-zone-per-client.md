# ADR 2: One zone per client, with an invalidation log

- **Status:** accepted, 2026-12-28. Takes the place of [ADR 1](0001-server-failures.md)
- **Covers:** the server, both clients, the Helm chart and the docs

The plan is the maintainer's. What was left open and decided while building it is
[listed apart](#left-open-and-decided-while-building), and so is
[what has been verified since](#what-was-still-to-verify).

## The plan

Word for word; only the headings are some levels lower.

### oxicache: one zone per client, with an invalidation log

#### 1. Goal
- A client uses only its **home zone**, and another zone only when home is down. Each client has its own home zone.
- Servers never talk to each other. They share only an **invalidation log**.
- When a server is away, its neighbours in the zone take its keys.
- A graceful restart keeps a server's data without bringing back outdated values.

**No backwards compatibility is preserved in any way:** not in the protocol, client APIs, settings, snapshot format or chart. Old code is removed, not deprecated. Old and new versions can't share a cluster.

#### 2. Terms
- **Owner:** the server the ring assigns a key to.
- **Stand-in:** the next server on the ring, used while the owner is away.
- **Update:** the data changed, so other copies are wrong. This is a plain `set`, or a `del`.
- **Fill:** storing what was read from the database after a miss. Other copies are still right. This is a `set` with a lease.
- **A zone is up** while at least one of its servers is. This minimum is configurable.

#### 3. Invalidation log
Servers write it to **NATS JetStream or Kafka**. An entry holds the key's hash and the server that wrote it, never the key or the value.

| log | contains | read by |
|---|---|---|
| **general** | plain `set`, `del`, `getdel`, an `expire` that shortens the TTL or finds no key, updates refused as too large | every server in every zone |
| **zone** | fills and successful adds, only while a server of that zone is away | servers of that zone |
| **state** | each server's latest "away" or "back" | servers of that zone |

- **Not logged:** reads, `persist`, counters and rate limits.
- **Fills stay out of the general log.** Otherwise zones would keep deleting each other's correct copies.
- **Retention:** 1 hour, by age only.
- **Wrong settings:** a server refuses a log that is set up wrongly, such as one that also drops entries by size.

##### Key hashes
- **Function:** rapidhash v3 in its standard form, 8 bytes. The server uses the same hash to find keys in memory.
- **Shared seed:** every server gets the same secret seed as a setting. Clients never see it. If it leaks, someone could choose keys that collide.
- **Mismatch check:** every message carries a few bytes of the hash of a fixed text. A starting server that finds a different value in the log refuses to start. A running one ignores such messages and writes an error.
- **Changing the seed or hash function:** stop all servers, then start them empty with a new log.
- **Two keys with the same hash:** the worst result is an extra miss.

##### Sending
- No operation waits for the log. Entries go into a queue in memory, where repeats of a key collapse into one.
- **When the log is down,** the server keeps retrying. The queue size is configurable: I estimate 64 MiB lasts about 7 minutes at 10,000 different keys per second.
- **When the queue is full,** the server drops entries and writes an error with the count to its own log.
- **When the log is back,** new entries go first and the backlog follows at a limited rate. Otherwise other zones would lose many keys at once.

##### Reading
A server deletes the key with that hash and cancels its lease. It skips its own entries, and reports how far behind it is as a metric.

For each log, it remembers the position and time of the last entry it read. These checks keep it from missing anything:

| check | if so | needed on |
|---|---|---|
| Was a number skipped? | fetch what's missing | NATS |
| Is the log's newest entry newer than my last one? | fetch the rest | NATS |
| Does the broker have older data than I've read? | read again from the time of my last entry | both |
| Have entries after my last one expired? | clear the cache | both |

The first check runs on every message. The others run every second, and before the server uses anything read over a new connection.

##### Per provider

| | NATS | Kafka |
|---|---|---|
| **Layout** | one stream per log | one topic per log, with one partition |
| **Message** | many hashes | one hash per record, which Kafka batches itself |
| **Delivery** | the stream republishes entries, and servers fetch only what they missed | each read waits up to 50 ms to collect more |
| **Spotting older data** | my last entry is gone from the end or has a different time | the first entry at my last entry's time comes before what I read, or the log ends before my position |
| **Collapsing in the broker** | off, because it needs too much memory | compaction, per writing server and hash |
| **Expired "away"** | the broker removes it and tells the servers | servers check its age themselves |
| **Needed settings** | connection pings every second | entry times set by the broker (`LogAppendTime`), and an error instead of a jump when a position is lost |
| **Traffic between zones** | not reduced | servers read from the broker in their own zone, so zone names must match |

**Brokers:** run at least three, with replicas, and count an entry as written once most of them have it.

#### 4. Server lifecycle

**Leaving**
1. Announce "away" and wait a second. The zone's other servers start logging fills.
2. Stop listening and finish open requests. Clients move to the stand-ins.
3. Send the remaining entries.
4. Save the snapshot with the position and time of the last entry read from each log.

If "away" can't be announced, no snapshot is saved.

**Returning**
1. Check the saved positions against the logs. If entries after them have expired, or the log can't be reached, start empty.
2. Otherwise load the snapshot and replay the logs from there.
3. Start listening. Until then, stand-ins keep serving.
4. Announce "back". The others keep logging fills for 30 more seconds, because clients that ping every 15 seconds may not have noticed yet.

**Starting empty:** the server reads the log from the moment it starts listening, and announces "back".

**Crashing:** the server starts empty. No old snapshot can return, because loading one deletes it.

**Never returning:** "away" expires after the retention, and the others stop logging fills.

#### 5. Clients
- **Setup:** addresses are listed per zone, in failover order. With DNS, each zone has its own name.
- **Server down:** a refused connection counts at once, otherwise two failures in a row. Clients ping it every 15 seconds.
- **Lost answer to an update:** the server may have applied it without logging it. The client sends a `del` for that key to the next server, which logs it. Repeating a `set` could overwrite someone else's newer value.

**Switching zones**
1. While its current zone is up, a client stays there. The only exception is going home.
2. When its current zone goes down, it tries home first, then the other zones in order, until one is up. Zones it used before count too.
3. It repeats this every time its current zone goes down.
4. If no zone is up, calls fail, and it keeps trying all of them every 15 seconds.
5. From another zone, it returns home once half of the home servers have been up for 30 seconds, so the first one back isn't flooded.

In any zone, the client behaves exactly as at home.

#### 6. Counters and rate limits
They are per zone, so a limit applies separately in each one. A `set` or `del` of a counter also removes that counter in the other zones.

#### 7. Upgrades
Servers restart one at a time within each zone, and all zones run at once. The chart waits 20 seconds after each server, so clients notice it's back before the next one stops.

The exception is a version that changes the hash function, which needs the full stop from section 3.

#### 8. Running without a log
This is allowed only within a single zone, and needs no shared seed. Snapshots then work only with exactly one server. With several, only the TTL clears a stand-in's leftover values.

#### 9. What gets removed
- cross-zone reads, copies, writes and deletes
- `confirm`, `flush()` and the client's list of missed changes
- the shared home zone chosen by name, and picking the fastest zone
- zone-by-zone upgrades and the chart's `OnDelete` mode
- today's hash function with its extra `spread` step, and the random seed per start when a log is used

#### 10. Accepted limits
- **Restarts cause misses:** about a third of a zone's keys with 3 servers, a tenth with 10. A crash causes them twice.
- **Zones differ briefly** until an update has been read from the log. If its entry is lost, they differ until the TTL ends, or until the key is evicted or changed again.
- **Entries are lost** when the queue overflows, when a server crashes before sending them, or when the brokers lose data nobody has read yet.
- **Broker failover delays updates.** After a leader was killed, NATS needed about 4 seconds and Kafka 10–15.
- **Silent database changes**, without a `set` or `del`, are only cleared by the TTL.
- **Lagging database replicas** can put an old value back after an update.
- **Data that exists only in the cache** is lost when clients change zones.
- **A failed zone's load** moves to another one, which needs room for it. With the default minimum, the last server of a failing zone gets all of its load first.
- **Every server reads every update.** At 50,000 updates per second, that costs each server about 2% of one core on NATS and 4% on Kafka.
- **The log can't be read by people,** because it shows hashes instead of keys.

#### 11. Verified so far
- **Hash:** as evenly spread as today's. The server's time per request changed by −3% to +1%.
- **NATS:** with the checks, readers missed none of about 590,000 deliveries while connections and brokers failed.
- **Kafka:** none of about 350,000, also with compaction on.
- **Expired entries:** noticed every time on both.
- **Traffic:** hashes cut the log's data by more than half. On Kafka, same-zone reading removed all traffic to servers from other zones.

These tests used Go clients on one x86 machine, and killed processes rather than cutting power.

#### 12. Still to verify
- **The real server:** it must pass the same fault tests as part of the test suite.
- **Delete by hash:** the core stores the hash with each entry, but has no such operation yet.
- **NATS with replicas:** its CPU use.
- **ARM:** the speed of the hash.

**Later:** global counters and rate limits. (do not make it now)

## Left open, and decided while building

These are not the maintainer's words. They can change without changing the plan.

**What is logged**

- An update is logged also if it was refused as too large, since the key is gone then, and a `getdel` also if it
  found nothing: this server may stand in for one that had the key.
- A `set` with a lease that is refused as too large is not logged. Other copies are still right.
- Fills are logged from the start of a server until it has read who is away, and while the log is down as they
  were before. To log too many costs little, and to miss one leaves an old value.

**Leaving and returning**

- A server announces "back" whenever it starts, also after a crash and when it never said "away".
- It starts empty also if the state log does not have it as away, if its snapshot is of another server, seed or
  set of logs, or if the broker has older data than it has read. A running server reads again from 10 s before
  its last entry in that last case.
- Waiting has an end: 10 s to reach the log at a start, 60 s to replay it, 5 s to announce "away", 10 s to send
  what is left. A server that starts without reaching the log starts empty, and follows it once it is there.
- Without a log, a snapshot is not loaded if it was kept with one. A snapshot of another version is removed.

**The log**

- What the queue had while the log was down is sent at 10,000 entries a second. That is slow enough for zones
  to refill what they lose, and 64 MiB of it are through in 7 minutes.
- A broker that refuses the login, has too few brokers for `--log-replicas`, or has a log set up wrongly, keeps
  the server from starting. One that cannot be reached, or whose certificate is not trusted, does not: the cache
  is worth more than the log.
- The secrets inside rapidhash are derived from the seed as well. With the standard ones, some keys collide
  whatever the seed is.

**What clients need to know**

- A server says whether it has a log, in the answer to `AUTH` and in the HTTP header. With one, a lost update is
  deleted through the next server. Without one that server would tell nobody, and only the one that lost the
  answer can delete the key, so it is asked again if it is still up.
- A server without a log is not used in a cluster of several zones, nor one that is in another zone than it is
  listed for. If a client finds that as it connects, connecting fails.

**What clients do**

- An update that could not be delivered at all is made up for like one whose answer was lost: often it cannot be
  told which of the two it was. A `del` then returns what the second one found, and everything else its error.
- Counters, rate limits, adds, fills and `persist` are not made up for. They make no other copy wrong.
- Home is the zone that the client is told, or else the one in `OXICACHE_ZONE`, or else the first of the list.
- A client connects to another zone only when it needs it, and closes those connections when it leaves.
- Calls made while a client looks for a zone wait for the outcome.
- If no zone is up, a call still tries the key's own server, as a ping would. If a zone needs more than one
  server to be up, it fails at once instead, to spare the last ones the load.
- Before a client goes home it asks the servers there once more.

**The chart**

- A zone has its own headless Service, and so its own DNS name, and its own disruption budget.
- It refuses several zones without a log, and snapshots for several servers without one.

## What was still to verify

| what | now |
|---|---|
| The real server under the same faults | `crates/server/tests/brokers` runs it against real NATS and Kafka while brokers are killed and connections cut, also with older disks, expired entries and whole restarts. CI has a job for each. In the longest runs 135,840 deliveries on NATS and 294,760 on Kafka were all read |
| Delete by hash | The core has it, and it cancels the key's lease |
| NATS with replicas | With 50,000 updates a second, three brokers with 3 replicas take 9, 10 and 17 % of a core, against 3, 3 and 8 % with one |
| The hash on ARM | Not measured: there was no ARM machine |

The cost of a reader, at 50,000 updates a second, was 1.0 to 1.3 % of a core, for a server that has none of
the keys. All numbers are in the [performance notes](../performance.md).

## Consequences

- A cluster of several zones needs NATS or Kafka, which someone has to run.
- Code that fills misses with a plain `set` has to use leases once there are several zones, or the zones delete
  each other's copies.
- A lock or a limit for all zones is not to be had from the cache. Its users have to share one zone.
- The plan's own list, [Accepted limits](#10-accepted-limits), holds.
