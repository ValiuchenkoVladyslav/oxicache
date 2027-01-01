# Regression policy

When something breaks, oxicache gives up a part of what it does and keeps running, rather than failing as a whole. This
page calls that *regressing*, and lists every place where it is done on purpose, with what can be wrong as a result.

**What is listed here is decided.** It stays as it is even where the result is wrong for a while, or for good. A report
that it happens is not a bug report, and it will not be fixed. A report that one of these does more harm than the table
says is welcome.

How clusters work is in [another document](clusters.md), as is [what can still go wrong](clusters.md#what-can-still-go-wrong)
in them for all reasons together.

## The rule

A cache that is down hurts everything behind it, and a miss only costs one read of the source. So:

- **May be given up anywhere:** hits, a saved cache, one connection, or one server's items of a batch.
- **May be given up only where this page says so:** that an old value is gone at once, so it may be read until its TTL
  ends; and that all clients see the same locks, counters and rate limits.
- **Is never given up:** that an update which is not known to have been made is an error, that nothing is sent twice that
  would count twice, and that a client needs the token, over TLS where that is set.

This is why every entry needs a TTL, and why a lock here must not guard anything that breaks if two clients hold it.

## Where the server regresses

| when | instead of failing | what can be wrong then | how to notice |
|---|---|---|---|
| The directory of `--snapshot` cannot be used, and there is a [log](clusters.md#the-invalidation-log) | It starts empty and does not save its cache when it stops | The cache is lost twice, now and at the next restart. A mistyped path does not stop an upgrade. If the directory is back, it is not used before a restart. An older snapshot in it can be loaded later, with old values, if the brokers lose what this server said, or if it runs with another log or none before or after | `oxicache_snapshot_up` is 0, and an error is logged |
| A snapshot is damaged, or of another version | It loads what is whole, or starts empty | Entries are missing | A warning is logged |
| It is not certain that a snapshot is still right: it crashed, was away for over an hour, could not say that it leaves, or the snapshot is not the one it left last | It starts empty | A cache that was still good is lost | A warning or an error is logged, but after a crash only that there is no snapshot |
| The snapshot cannot be saved when it stops, on a full disk say | It stops without | The cache is lost | An error is printed, and the exit code is 1 |
| What was logged since the snapshot cannot be read within 60 s | It starts empty | The same | An error is logged |
| The log cannot be reached for 10 s at the start | It starts empty, and without the log for now | The same as in the next row. Old values can also be filled in if its clock is over 10 s ahead of the brokers' | `oxicache_log_up` is 0, and an error is logged |
| The log is lost while it runs | It goes on, and its updates wait in a queue | Other servers have old values for as long as that lasts, or until their TTL ends if this one crashes or is stopped before the queue is sent | `oxicache_log_up` is 0, `oxicache_log_queued` grows |
| That queue is full | It drops keys | Other servers keep the old values of those keys until their TTL ends | `oxicache_log_dropped_total` |
| Entries of the log expired before it read them | It empties its cache | A cache that was mostly good is lost | `oxicache_log_cleared_total` |
| Another version of oxicache writes to its log | It ignores those entries | It keeps old values of what those servers change, until their TTL ends | `oxicache_log_foreign_total` |
| The kernel refuses memory for a request of more than 4 MiB | It closes that connection and serves all others | The client is not told why. It sees a lost connection, and does not know what became of the updates it had not had an answer to | A warning is logged, once a minute at most |
| A new certificate cannot be read on `SIGHUP` | It keeps the old one | The old one may expire | An error is logged |
| The limit on open files is too low for `--max-conns` | It starts, and takes as many connections as leave files for the rest | Connections wait before that number is reached | A warning is logged, and `oxicache_max_connections` is lower |
| No lease can be granted | It answers a plain miss | Several clients compute the same value | It is not counted |

## Where the clients regress

| when | instead of failing | what can be wrong then | how to notice |
|---|---|---|---|
| A server is down | The next one in its zone takes its keys | They are missed. Locks, counters and rate limits start anew, so two clients can hold one lock. Without a log, a value that this one kept from an earlier absence can be old | `live()` |
| A zone is down | Another zone is used | The same, and requests take longer | `live()` |
| A server refuses the client: another token or protocol, or it is not of the zone it is listed in | A client that runs goes on without it. One that starts does so too, [if there is a log](#a-server-that-refuses-some-of-the-clients) | See [below](#a-server-that-refuses-some-of-the-clients) | `live()`, the client's own log, and `oxicache_auth_failures_total` at the server |
| A server fails during a batch | Its items have the error, and the others their results | The call succeeds though some of its writes failed. **Code that does not look at the result of every item does not find out** | The result of each item |
| The connection is lost before a read is answered, or a batch of only `get` and `ttl` | It is sent once more, but not if the server had fallen silent, nor over HTTP: then it fails | The call takes longer. The server may count the read twice, and draw twice for an early refresh | It is not logged |
| An update is not answered | The key is deleted through the next server. The call fails all the same, but a `del` succeeds if that worked | A value that had just been stored is missed. A `del` can say that there was no such key though there was. If no server can be reached, the old value stays until its TTL ends | The error, which does not tell these apart. If the key could not be deleted, that is logged |
| DNS fails | The servers known before are used | A new server is not used, and one that is gone is still tried | It is logged |
| A value is LZ4-compressed, and the TypeScript client reads it over HTTP | It is a miss | It is one every time, until the value is stored without compression | It is logged |

The TypeScript client logs with `console`, and DNS failures to `onError` if that is given. The Rust client logs with its
`tracing` feature, and **nothing without it**.

### A server that refuses some of the clients

This happens while a token is being changed, or if one server was given a wrong one. The clients it refuses have its
keys at the next server, and the others still at that one. That lasts for as long as it refuses them.

| | with a log | without |
|---|---|---|
| Cached values | An update by either side deletes the other's copy, normally within milliseconds | **Old values can be read** until their TTL ends |
| Fills with a lease | One client of each side computes the value | The same |
| Locks | **Both sides can hold the same one** | The same |
| Counters | **Each side has its own, and they are never added up** | The same |
| Rate limits | Each side has its own, so up to twice as much is let through | The same |

So a client starts without such a server only if it has a [failover policy](../README.md#when-something-fails), enough
others of the zone are up, and all that answer have a log. If not, it tries the next zone, and if there is none, the
refusal is an error. This check does not see everything, and that is accepted too:

- A server that refuses the token does not say whether it has a log.
- That a server has a log means that one is set, not that it is connected, or that it is the same one as the others'.
- A server without a log that is down while the client starts is not noticed.
- A client that already runs goes on without the server, log or not.

So with a log, a wrong token does not stop a deployment. Watch `live()` or what the clients log after changing one.

## Where it fails

Some things have no part that could be given up, or it would not be noticed until much later. Failing is cheapest at
the start: the other servers of the zone have the keys meanwhile, and an upgrade stops at the first server that does
not come up.

**A server does not start** if:

- a setting is missing, invalid or contradicts another one, or the certificate or its key cannot be used;
- an address or a socket it is to listen on cannot be had;
- the brokers refuse its login, or the log is of another version or is set up to lose entries;
- the directory of the snapshot cannot be used and there is no log, or none that it can reach. It could not rule out then
  that an old snapshot is loaded later;
- the file of the snapshot is not one, belongs to another user, or is an old one that cannot be deleted;
- the system does not let it use io_uring, start its threads or lock the little memory it needs.

**A server ends** if it finds its own data inconsistent, as it could not trust what it serves. It also does if memory is
refused for its entries, a large `set` over TCP among them, or for small buffers. Nothing makes up for that where it
happens, so leave it more memory than its capacity.

**A client gets an error** if:

- no zone is up, or its own settings are wrong;
- servers are refused, and [no others may take their place](#a-server-that-refuses-some-of-the-clients);
- an update was not answered. An `add`, `incr`, `decr`, `getdel` or `persist`, a lease and a token bucket are never asked
  for again, since the first time may have counted;
- a value cannot be decoded. As a miss, a mistake in the code or a damaged value would stay hidden. A
  `getdel` that fails so has deleted it all the same, as it does in TypeScript over HTTP if it is LZ4-compressed.

## Known gaps

These go wrong in the same way, but nobody decided that they should. They are open.

- **An old snapshot can be loaded by a server without a log** if the volume with it is missing for one start, and its
  empty mount point can be written to. The server then runs with a snapshot of its own there. When the volume is back,
  however much later, the older one is loaded, with values that were changed in the meantime. The same happens if the
  volume is put back from a backup. With a log the server notices, and starts empty. Without one it has nowhere to look
  that up, so do not let it write to the mount point: it then does not start without the volume.

## Adding to this page

A new fallback has to meet the [rule](#the-rule), and:

- have a metric or a line in the log, unless the caller gets the right answer or an error;
- have a test that it regresses, and one that what it must not give up still fails;
- be listed here, with what can be wrong as a result.
