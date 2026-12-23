# compare

oxicache against memcached, Valkey, Pogocache and Pelikan (its Segcache server): throughput,
CPU, latency, memory and hit ratio. Run from the repo root.

```sh
bench/compare/build.sh                                      # fetch and build all five, pinned
bench/compare/perf.sh perf.txt                              # 5 rounds, about 3 min each
bench/compare/hitrate.sh hit.txt synthetic                  # 12 key traces, 32 MiB; about 20 min
bench/hitratio/meta.sh fetch mc-1 3000000
bench/compare/hitrate.sh hit.txt trace meta bench/hitratio/traces/meta-mc-1.3000000.zst 64 256
bench/compare/summary.py perf perf.txt                      # Markdown tables
bench/compare/summary.py hitrate hit.txt
```

| file | what |
|---|---|
| `build.sh` | the servers at pinned versions, into `servers/` (ignored by git), and the two programs below |
| `servers.sh` | how each server is started: the one place to look for a setting |
| `load/` | the load generator: one program for all three protocols |
| `perf.sh` | nine shapes of load per server, a different server first each round |
| `hitrate.sh` | replays through `bench/hitratio`, which has the traces and their formats |
| `pelikan-nodelay.patch` | the one change made to any of them (see below) |

## What is held equal

- **Threads.** Every server gets one worker per CPU (`THREADS`), and so does the generator.
  They share the machine; nothing is pinned. Requests per second are then what server and
  generator do together, and the server's own cost is its CPU per request.
- **The load.** One generator sends the same keys and values, in pipelines of the same length
  written at once, whatever the protocol. It reads the server's CPU time itself, at both ends of
  the measured window. `bench/memtier/compare.sh` has two generators instead, and judges by CPU
  alone for that reason.
- **The memory limit.** The same number goes to each server's own setting. They do not all mean
  the same by it, so every table has one of the peak resident memory beside it.
- **No TTLs.** A replay compresses days into minutes: no realistic TTL would run out in it.
- **Values** are the same bytes everywhere. oxicache is sent them raw in `load`, and as
  MessagePack of the same length in the replays.

## What is not a default, and why

| server | setting | why |
|---|---|---|
| all | threads, port, connections, memory limit | the comparison |
| Valkey | `--save "" --appendonly no`, `allkeys-lru` or `allkeys-lfu` | a cache; by default it snapshots and does not evict. Both policies are replayed; the load runs use LRU |
| Pelikan | hash table sized for the objects that fit and taken off its limit | the table is fixed at start and not part of `heap_size`: too small and it evicts for want of slots |
| Pelikan | 256 KiB segments where every object is small | it evicts by the segment. At 32 MiB they missed 0.279 of `shift` against 0.304 with the default 1 MiB, and 0.206 of `zipf` against 0.211 |
| Pelikan | `TCP_NODELAY` (`pelikan-nodelay.patch`) | it has no setting for it, and without it a pipeline waits 40 ms at a time for the client's delayed ACK |
| Pogocache | memcached's protocol, not RESP | the two were level |

## What would have made a hit ratio wrong

- **Pogocache's limit.** It compares its resident memory with the limit once a second, and evicts
  one entry for each it adds while the last look was over. What it stores in a second that began
  under the limit, it keeps. A replay writes many times the limit in a second, so once Pogocache is
  within 5 % of it `hitratio` holds writes to 5 % of the limit per second (`src/pace.rs`). The load
  runs do not: see its memory in `evicting`.
- **Clocks.** Valkey's LRU counts in seconds and its LFU decays by the minute. Replays are held to
  40,000 requests/s (`RATE`), which gives the LRU its due (at full speed, alone on the machine, it
  missed 0.254 of `shift` against 0.249). The LFU's minute stays far too long for a replay of two,
  so Valkey LFU is at its worst here where popularity moves.
- **Order.** A batch never reads a key twice, or one it has just written, so every server sees the
  trace in its exact order. Until a cache is full they all agree with an exact LRU to the last hit.
- **Refused writes.** Pelikan answers `SERVER_ERROR` to some SETs, when its eviction finds no
  segment to free. They are counted, not repeated, and the key misses again.
