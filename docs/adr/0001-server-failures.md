# ADR 1: What clients do about a server that fails and comes back

- **Status:** superseded by [ADR 2](0002-one-zone-per-client.md) on 2026-12-28; accepted, 2026-12-23
- **Covers:** both clients, the Helm chart and the docs

The plan and the messages after it are the maintainer's. Where a later message and the plan differ, the later
one counts. What was left open and decided while building it is [listed apart](#left-open-and-decided-while-building).

## The plan

Word for word; only the headings are some levels lower.

### oxicache resilience plan

**Goal:** when a server fails and returns, old data disappears quickly, requests don't wait on dead servers, and an empty server doesn't flood the source behind the cache. All the work is in the clients, the Helm chart and the docs. The server itself doesn't change.

**Rule: snapshots only when there is exactly one server.** With two or more, a restarted server always starts empty, so it can't bring deleted data back.
- The Helm chart refuses the combination, and the README's systemd example drops `--snapshot`. On plain machines this is a documented rule, since servers don't know about each other.
- **From:** Netflix, which [refills restarted servers from a healthy copy](https://blog.bytebytego.com/p/how-netflix-warms-petabytes-of-cache).

#### Stage 1: make empty restarts cheap

**1. Fill an empty server from the other zone**
- On a miss, the client copies the value from the other zone into its own, only if the key isn't already there. Lease reads do this too, instead of going straight to the source.
- The copy gets a short TTL, never longer than the original has left.
- **From:** Facebook ([filling on a miss](https://pdos.csail.mit.edu/6.824/papers/memcache-fb.pdf), [TTL on the copy](https://github.com/facebook/mcrouter/wiki/List-of-Route-Handles)).
- **Ours:** limiting the copy to the original's remaining time.

**2. Upgrade one zone at a time**
- Restart a few servers, wait for the hit rate to recover, then continue. Restarting both copies of a key together loses it.
- The Helm chart currently upgrades every zone at once.
- **From:** Facebook, which [paces upgrades by database load](https://pdos.csail.mit.edu/6.824/papers/memcache-fb.pdf).
- **Ours:** going zone by zone.

#### Stage 2: dead servers don't slow anyone down

**3. Check dead servers in the background**
- A ping tests whether a server is back, instead of real requests that stall.
- A refused connection counts as dead at once; timeouts need several in a row.
- **From:** Facebook ([mcrouter](https://github.com/facebook/mcrouter/wiki/Features)).

**4. Read a dead server's keys from the other zone**
- The client looks each key up in the other zone's own ring, so zones can differ in size. The other zone needs spare memory and capacity for the extra keys.
- Today the keys move to the dead server's neighbours, leaving copies that can go stale later.
- Locks, counters and rate limits keep working as they do now.
- **From:** Netflix ([zone fallback](https://github.com/Netflix/EVCache/wiki/Overview)).

#### Stage 3: handle changes a server missed

**5. Remember missed changes in memory and replay them**
- If a server doesn't confirm a `set`, `del`, `expire` or `persist`, the client remembers the key, once per key.
- When the server answers again, the client deletes that key in every zone, because another zone may have copied the old value. The next read refills it.
- This also covers the moments after a restart when one client already uses the server and another still thinks it's down.
- The list has a size limit. Keys past it are left to their TTL.
- **From:** Facebook, which [logs and replays failed deletes](https://engineering.fb.com/2014/09/15/web/introducing-mcrouter/), and Netflix, which can [record failed writes for a repair process](https://netflix.github.io/EVCache/introduction).
- **Ours:** keeping the list in client memory, and deleting in every zone.

**6. Choose how many zones a write or delete waits for**
- With "all", a missed zone returns an error instead of OK, and the app can retry. Lambdas need this, since they don't live long enough to replay.
- **From:** Netflix ([latch](https://netflix.github.io/EVCache/features)).

#### Failures I reproduced

| Failure | Fixed by |
|---|---|
| Deleted keys return after a snapshot restart | The snapshot rule |
| An empty zone sends every lease read to the source | 1 |
| Requests stall on every retry of a hung server | 3, 4 |
| A cut-off zone keeps serving deleted keys | 5, once the connection returns |

Each fix gets an automated test of its failure, in both the Rust and TypeScript clients.

#### What stays exposed
- **Network cuts:** old values can be read until the replay. If the app restarts first, its list is lost and only the TTL clears those keys.
- **A rare race in item 1:** a value copied at the moment it's deleted can stay until the copy's short TTL runs out.
- **All zones down at once:** everything is lost, and the source takes the full load.
- **One zone with several servers:** each restart loses that server's keys, and items 1 and 4 don't apply.

## Later messages

In order, all of 2026-12-23. The first version of item 5 did not do what the plan says: it sent the deletes to
the returning server, waited for its answer, and deleted in the other zones only what that server still had.

1. "explain replay change. do you mean when ttl is expired you won't delete it in other zones?"
2. A question: why a client sends server B a delete for `k` again after B was unreachable, and whether that is
   in the plan. (It is: item 5.)
3. "no your change made them sequential. run in parallel, no matter the answer revert that change"
4. "run deletions in parallel revert the change making them run sequentially and wait for answers"
5. "skip only for expired ttl"
6. "main just moved. update your branch, anything in ADR takes priority if main is conflicting with it"

So item 5 reads:

- When a server answers again, the client deletes each key it missed in every zone **in parallel**. It neither
  waits for the returning server's answer nor looks at it before it deletes in the others.
- A delete in the other zones is skipped **only if the TTL of the value that was set has run out** by then.

And where `main` and this record conflicted as it was merged into the branch of this work, this record won.

## Left open, and decided while building

These are not the maintainer's words. They can change without changing the decision above.

- *Answers again* means that it answers a ping. Until then nothing is deleted anywhere, or the other zones would
  lose good values every second that a server is down.
- The returning server is sent the delete for a value that has run out too, as it may have an older one.
- A key that the client has set or deleted again since, and that the server confirmed, is not missed any more.
- `incr`, `add` and `getdel` are decided in the home zone and then delete the copies in the others. If a server
  misses such a delete, the home zone is not sent it later: it has the right value, and "locks, counters and
  rate limits keep working as they do now".
- An integer is not copied into another zone, or for a lease into the home zone: it may be a counter, which would
  go when the copy does.
- A copy lives for 60 s at most. The list of missed changes takes 32 MiB at most.
- What a server misses while it is being told the rest does not keep it from being used, or a client that writes
  all the time would never get it back.
- With several zones the chart's StatefulSets are `OnDelete`, for an upgrade to go zone by zone.

## Consequences

- What was written while a server was down, and has not run out, is read from the source once after it is back.
- A lock can be lost. One client gives it back with `del` while a server of another zone is down, another takes
  it, and the first client's replay deletes it when the server returns. The same goes for a counter that is set
  or deleted meanwhile and then counted on. Only a conditional delete on the server would prevent that, and the
  server doesn't change.
- The plan's own list, [What stays exposed](#what-stays-exposed), still holds.
