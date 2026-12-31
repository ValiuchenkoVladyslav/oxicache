# How clusters and zones work

What servers and clients do in a cluster, why, and what it costs. If you only want the last part, go to
[Tradeoffs](#tradeoffs). How to set a cluster up is in the [README](../README.md#clusters-and-zones), and the exact
formats are in the [protocol](protocol.md#zones).

```
        zone eu-1a                          zone eu-1b
  clients ──► a-0  a-1  a-2           clients ──► b-0  b-1  b-2
               │    │    │                         │    │    │
               └────┴────┴───── the log ───────────┴────┴────┘
                             (NATS or Kafka)
```

- **A server** holds keys and knows of no other server.
- **A zone** is a group of servers that split all keys between them. It is a whole cache by itself.
- **A client** decides which server has a key. It uses the servers of one zone, its **home**, and another zone only
  while home is down.
- **The invalidation log** is how servers learn that a key they hold was changed elsewhere.

## Which setup to choose

| setup | what you get | what you give up |
|---|---|---|
| One server | The least to run. It can keep its cache across restarts | Nothing takes over while it is away |
| One zone, no log | More capacity, and neighbours take over for a server that is away | Every restart starts empty, and after one some old values can be read until their TTL ends |
| One zone with a log | The same, but servers keep their cache across restarts and no old values come back | You run NATS or Kafka |
| Several zones with a log | The cache survives the loss of a zone, and requests stay within their zone | You run NATS or Kafka, need memory for each zone, and zones differ for a moment after a change |

Several zones without a log are not possible: clients refuse such servers, as nothing would tell one zone what
changed in another.

## Within a zone

**Owner.** Consistent hashing gives every key one server, its owner. All clients work it out alike, from the names of
the servers. Adding or removing a server moves only that server's share of the keys.

**Stand-in.** While the owner is away, the next server on the ring takes the key. It starts without it, so the first
read is a miss.

**Who is away** is for each client to find out:

- A refused connection counts at once, and other failures after two in a row.
- A server that is away gets no requests, only a ping every 15 seconds.
- One that refuses the client's token, or is not what the client was told, is away for that client, until somebody puts
  it right.

So for some seconds one client may still use the owner while another uses the stand-in, and both servers have the key.
If the owner refuses one of them, that lasts for as long as it does. With a log it does cached values no harm, since an
update at one removes the copy at the other. Without a log the owner could keep an old value and answer with it. So a
client that starts goes without a server that refuses it only if the others have a log, and else fails. One that runs
already goes on in either case.

**Leases** let one client refill a missing key while the others wait. They also keep an old value out: if the key is
changed after the client has read the source, its lease is gone and the late `set` stores nothing.

## Several zones

Each zone fills its own cache. A client never reads from, writes to or deletes in another zone while its own is up.

**Which zone a client uses**

1. While its current zone is up it stays there. The only exception is going home.
2. When its current zone goes down, it tries home first and then the others in the order they are listed.
3. If no zone is up, calls fail, and it tries all of them again every 15 seconds.
4. From another zone it goes home once half of the servers there have been up for 30 seconds, so that the first one
   back does not get everyone's load.

A zone is up while at least one of its servers is. With `min_up` you can ask for more, but for fewer than it has: in an
upgrade every zone is without one of its servers.

**Updates and fills.** The servers have to know why a value is stored:

| | what it means | how you say it | other copies |
|---|---|---|---|
| Update | The data changed | a plain `set`, or `del` | are deleted in all zones |
| Fill | It was read from the source after a miss | `get` with a lease, then `set` with its token | stay, as they are right |

An update does not send the new value to the other zones. It only removes the old one, and each zone reads the new one
from the source when it needs it.

**Each zone counts for itself.** Counters, rate limits, locks taken with add, and leases exist once in every zone.

## The invalidation log

After an update a server writes the key to the log, never the value. Every server reads it and deletes what it has
under that key. There are three logs:

| log | what is in it | who reads it |
|---|---|---|
| general | every update | all servers |
| zone | what is filled while a server of the zone is away | the servers of that zone |
| state | which servers are away or back | the servers of that zone |

Fills stay out of the general log, or zones would keep deleting each other's right copies. They are in the zone's log
only for the server that is away: its own copy may be older than what a stand-in has stored meanwhile. A server
that has lost the brokers, or gets no answer from them, cannot hear who leaves, so until that is over it takes someone
to be away.

**Nothing waits for it.** A `set` or `del` is answered as soon as the server has made it. Its key goes into a queue in
memory, where changes to the same key collapse into one. If the brokers are down the queue grows, and once it is full
(64 MiB by default) further entries are dropped and counted. Fills get no more than half of it. Once the brokers are
back, what waited goes out at 10,000 keys a second, so that it does not hold up new changes: a full queue takes minutes.

**How none is missed.** A server remembers how far it has read. Every second, and before it uses a new connection, it
compares that with what the broker has:

- If something was skipped, it fetches that.
- If the broker went back to older data, it reads a stretch again.
- If entries were deleted before it could read them, which takes an hour, it empties its cache, as it cannot know what
  it missed.

**Whole keys.** A hash of 8 bytes would be shorter, but it only means something to servers that hash alike. They would
have to share a secret seed, or anyone could choose keys that collide. As the log has the keys themselves, each server
hashes with a seed of its own that nobody has to know or set. In return, whoever can read from the brokers can read the
keys, and a key can have at most 64 KiB less a byte, so that a broker takes the message.

### NATS or Kafka

Take the one you already run. If you have neither, NATS takes less CPU and tells the zones sooner.

| | NATS JetStream | Kafka |
|---|---|---|
| Until another zone has deleted a changed key | about 7 ms | about 30 ms with many updates, and [about 0.5 s with few](#kafka-and-rare-updates) |
| CPU of each of three brokers, at 50,000 updates a second | 4 to 8 % of a core | 21 to 39 % of a core |
| CPU of each server that reads them | 0.7 % of a core | 0.6 % of a core |
| Delay after the leading broker was killed | 5 to 9 s | 10 to 15 s |
| Traffic between zones | each server's reads may cross zones | servers can read from the broker in their own zone |

All of this was measured on a single machine, so real networks add their own delay. Kafka's CPU was measured less than a
minute after it had started. Kafka's delay after a killed broker is from earlier tests with Go clients. Run at least
three brokers with replicas in either case.

#### Kafka and rare updates

With a `replica.selector.class` in its brokers, Kafka lets a server read from the broker in its own zone, which is
usually a follower. A follower learns that an entry may be handed out only with its next answer from the leader, and
with nothing else to send the leader takes up to 500 ms for that. With 2,000 updates a second this does not show: the
delay was 33 ms at the median.

| brokers | median | 99 % |
|---|---|---|
| With a selector: servers read in their own zone | 537 ms | 562 ms |
| The same, and `replica.fetch.wait.max.ms=50` | 70 ms | 96 ms |
| Without a selector, as Kafka comes: all servers read from the leader | 32 ms | 44 ms |

The second makes idle followers ask ten times as often, and the third sends the log's traffic between zones.

## Restarts

With `--snapshot` and a log, a server that is stopped keeps its cache and comes back without old values:

1. It says "away" in the log, with a number for the snapshot it is about to leave. The others in its zone start to log
   what they fill.
2. It finishes the requests it has, sends what is left in its queue, for which it waits up to 20 seconds if brokers have
   failed, and saves its cache in a snapshot, with that number and its place in the log.
3. When it starts, it loads the snapshot and reads what was logged since. Only then does it listen.
4. It says "back". The others go on logging fills for 60 seconds, as some clients have not noticed yet.

**When it starts empty instead.** The rule is to lose the cache rather than to serve a value that may be old:

- It crashed. A snapshot is deleted as it is loaded, so no old one can come back.
- It was away for more than an hour, or the log cannot be reached as it starts.
- It could not say "away", so nobody logged what it missed.
- It finds another snapshot than the one it left last. Its volume may have been missing for one start, which then used
  the empty directory below, or it was put back from a backup. What was changed since that snapshot is not in it.
- It cannot use the directory of its snapshot. There may be one all the same, for a later start to find, and that would
  lack what this server changes in the meantime. So it says "back" before it serves, and never "away": a snapshot is
  good only while the "away" with its number is the last that was said. It saves nothing when it stops. If it cannot
  reach the log to say so, it does not start.

**What a restart costs.** While a server is away, its share of the zone's keys is missed as far as it is asked for: a
third of the keys with 3 servers, a tenth with 10. With a snapshot that is all. After a crash or without a snapshot,
the same share is missed once more when it is back.

**Upgrades** restart one server at a time in each zone, and all zones at once. So every zone needs at least two servers,
which is the chart's default. With one, all zones are down at the same moment.

After each server there is a wait, for clients to notice that it is back before the next one stops. They ping it every
15 seconds, so 20 seconds do if its address stays the same. A pod comes back with a new one, and DNS may give the old
one for 30 seconds more. So the chart waits 45 seconds, and drains of nodes do too.

Some changes cannot be made one server at a time. Stop all servers for them, and start them with a new log:

- a version that changes the protocol or what is in the log, as it cannot run beside the old one;
- another log, as servers would not hear of each other's changes until all have it.

## When an answer is lost

If a connection breaks before an update is answered, the client cannot know whether the server made it, or wrote it to
the log. It then deletes the key through the next server, which logs that. Sending the `set` again could overwrite a
newer value.

The caller still gets the error, as the new value is not stored, but no old value stays behind. A `del` succeeds if the
second one did. If no server could be reached at all, nothing is deleted. The error does not tell these cases apart, so
repeat an update that failed.

Without a log only the server itself could have the old value, so that one is asked again if it is still up.

A batch goes to several servers at once. One that fails costs the items it was sent: each has the error, and is made up
for as a single update is, while the others have their answers. The call fails only if no server answered. So look at the
result of every item, writes included: that the call succeeded does not say that all of them were made.

## Tradeoffs

| choice | what it gives | what it costs |
|---|---|---|
| Servers do not know of each other | Nothing to elect or to agree on, and any server can fail alone | Clients do the routing, and may disagree for some seconds about who is up, or for as long as a server refuses some of them |
| One owner for each key, no replicas in a zone | All of a zone's memory holds different keys | A server that goes away takes its share with it, and the source gets those reads |
| A client uses one zone only | Requests stay within a zone, and a slow or dead zone holds up nobody else | A miss goes to the source even if another zone has the key. Every zone needs memory for its own copy |
| Updates delete and do not copy | The log carries keys and never values, and no zone stores what it does not use | After a change each zone reads the source again, once for every key that is still wanted |
| No operation waits for the log | Updates are as fast as with one server, and go on while the brokers are down | A `set` that succeeded says nothing about other zones. They may serve the old value a little longer |
| Every server reads every update | Servers keep no list of who has what, and clients can move to any zone | The work grows with updates times servers: 0.6 to 0.7 % of a core each at 50,000 a second |
| Fills are told from updates | Zones do not delete each other's right copies | Your code has to use leases for fills. With a plain `set` zones do delete each other's copies |
| Start empty when in doubt | No old value comes back | Some restarts lose a cache that was still good, and the source gets the load |
| Counters, limits and locks for each zone | They are as fast as a `get`, and work while other zones are down | A limit of 100 allows 100 in every zone, and a lock holds in one zone only |
| Clients stay away for 30 s after home is back | The first server back is not flooded | Requests cross zones for a little longer than they have to |
| A zone is up while one server is | The zone's cache is used for as long as possible | The last server gets the whole load first. Raise `min_up` if it cannot carry that |
| The log as a separate system | Brokers already solve storage, replicas and order | One more system to run. It can be down without stopping the cache, but zones then drift apart |

## What can still go wrong

Most of this is accepted on purpose: the [regression policy](regression.md) says what will not be changed, and what is
still open.

**An old value can be read** until its TTL ends, or the key is changed again or evicted, when:

- an entry of the log was lost: the queue was full, a server crashed before it had sent it or stopped while the brokers
  were down, or they lost data that not all servers had read;
- a server started while it could not reach the brokers, and its clock is more than 10 seconds ahead of theirs;
- the source changed and nobody called `set` or `del`, or the call, or its item of a batch, failed and was not repeated;
- the source has replicas, and a client filled the cache from one that lagged;
- there is no log, and a stand-in kept what it had stored from one absence of the owner to the next;
- there is no log, and a server refuses clients that were running before, while others still use it;
- a server did not see its snapshot for one start and did for the next, within an hour, and the log does not tell.
  That is when it ran with another log or none in between, when the log was down all that time, or when the brokers lost
  what it had said;
- a server without a log finds a snapshot that is not the one it left last, however old. Nothing tells it.

This is why every entry should have a TTL.

**Something can be lost:**

- What is only in the cache is gone when it is evicted, when its server crashes, and for clients that change zones. Keep
  nothing here that has no other source.
- A lock or a counter starts anew at the stand-in when its server goes away, or refuses the client. Two clients can hold
  the same lock then, so do not use one where that would do harm.

**Load can move:**

- When a zone fails, its clients go to another one, which needs room for them. It does not have what only the failed
  zone had, so the source sees more reads at first.
- If all zones are down, everything reaches the source.

**What to watch:** `oxicache_log_up`, `oxicache_log_queued`, `oxicache_log_behind_seconds`,
`oxicache_log_dropped_total` and `oxicache_log_foreign_total` in the [metrics](protocol.md#metrics). The last one
grows if servers of different versions share a log. `oxicache_snapshot_up` is 0 if a server runs without the snapshot
it was to have.

## How it is tested

`crates/server/tests/brokers` runs servers against real NATS and Kafka clusters. It kills brokers, cuts connections,
puts back older disks and lets entries expire, and checks that every server has read every entry: about 135,000
deliveries on NATS and 295,000 on Kafka, with none missed. CI runs it for every pull request. A test of the Rust client
has servers and whole zones hang, vanish and return at random, and checks that no server is left with an old value. The
TypeScript client is tested for each kind of failure by itself.

Not tested: brokers that lose power rather than being killed, and clusters on more than one machine. The other numbers
are in the [performance notes](performance.md#what-the-invalidation-log-costs-2026-12-30).
