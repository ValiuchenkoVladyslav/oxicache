# compare

oxicache against memcached, Valkey, Pogocache and Pelikan (its Segcache server): throughput,
CPU, latency, memory and hit ratio. Run from the repo root.

```sh
bench/compare/build.sh                                      # fetch and build all five, pinned
bench/compare/perf.sh perf.txt                              # 5 rounds, about 4 min each
bench/compare/hitrate.sh hit.txt synthetic                  # 12 key traces, 32 MiB; about 45 min
bench/hitratio/meta.sh fetch mc-1 3000000
bench/compare/hitrate.sh hit.txt trace meta bench/hitratio/traces/meta-mc-1.3000000.zst 64 256
bench/compare/summary.py perf perf.txt                      # Markdown tables
bench/compare/summary.py hitrate hit.txt
bench/compare/hard.sh hard.txt                              # oxicache and memcached, 4 min
bench/compare/summary.py hard hard.txt
```

| file | what |
|---|---|
| `build.sh` | the servers at pinned versions, into `servers/` (ignored by git), and the two programs below |
| `servers.sh` | how each server is started: the one place to look for a setting |
| `load/` | the load generator: one program for all three protocols |
| `perf.sh` | nine shapes of load per server, a different server first each round |
| `hard.sh` | the [worst traffic there is](#hard-mode), with memory and CPU time watched: a test as well |
| `hitrate.sh` | replays through `bench/hitratio`, which has the traces and their formats |
| `pelikan-nodelay.patch` | the one change made to any of them (see below) |

## Results

Measured 2026-12-23 on a 4-vCPU virtual machine (Xeon at 2.1 GHz, 16 GB, Linux 6.18), 4 threads
for each server. It is a small shared machine: compare the columns with each other, not with
other pages. memcached 1.6.47, Valkey 9.2.2, Pogocache 1.3.2, Pelikan `cb2b7c0`,
oxicache at 7af5488: before round 56 of `docs/performance.md`, and before zones.

### Load

Medians of 5 rounds; `perf.sh` has the shapes.

Requests per second, lowest and highest round in parentheses

| | oxicache | memcached | Valkey LRU | Pogocache | Pelikan |
|---|---|---|---|---|---|
| get-pipelined | **4.32M (3.61M–4.77M)** | 1.37M (1.19M–1.43M) | 821k (753k–848k) | 2.26M (1.96M–2.80M) | 384k (350k–407k) |
| set30-pipelined | **3.60M (2.71M–3.63M)** | 1.08M (958k–1.13M) | 766k (597k–826k) | 2.07M (1.92M–2.23M) | 387k (361k–418k) |
| zipf-pipelined | **4.29M (3.41M–4.71M)** | 1.77M (1.53M–1.93M) | 1.02M (816k–1.11M) | 2.38M (2.06M–2.63M) | 387k (339k–431k) |
| get-single | **468k (347k–479k)** | 332k (292k–359k) | 205k (195k–233k) | 403k (332k–434k) | 335k (325k–371k) |
| set10-single | **425k (355k–442k)** | 315k (301k–329k) | 207k (197k–233k) | 385k (344k–433k) | 327k (298k–341k) |
| multiget16 | **304k (233k–313k)** | 91k (86k–98k) | 91k (78k–99k) | 166k (154k–199k) | 115k (111k–124k) |
| get-1k-pipelined | **3.33M (2.90M–3.91M)** | 1.18M (1.18M–1.25M) | 721k (610k–810k) | 1.96M (1.70M–2.09M) | 337k (334k–393k) |
| evicting | **2.80M (2.37M–3.06M)** | 814k (743k–845k) | 686k (662k–732k) | 2.34M (2.12M–2.51M) | 417k (356k–441k) |

Server CPU per request, µs

| | oxicache | memcached | Valkey LRU | Pogocache | Pelikan |
|---|---|---|---|---|---|
| get-pipelined | **0.43** | 2.09 | 3.84 | 1.11 | 6.53 |
| set30-pipelined | **0.54** | 2.57 | 4.19 | 1.21 | 6.22 |
| zipf-pipelined | **0.43** | 1.45 | 3.05 | 1.01 | 6.11 |
| get-single | **4.22** | 6.55 | 12.14 | 5.00 | 6.43 |
| set10-single | **4.58** | 6.84 | 12.18 | 5.22 | 6.67 |
| multiget16 | **6.54** | 30.88 | 32.16 | 14.61 | 23.04 |
| paced | 18.75 | 18.75 | 42.62 | **17.62** | 18.12 |
| get-1k-pipelined | **0.60** | 2.35 | 4.44 | 1.28 | 7.24 |
| evicting | **0.71** | 3.23 | 4.73 | 1.10 | 5.92 |

Latency at 40,000 requests/s (`paced`), µs

| | oxicache | memcached | Valkey LRU | Pogocache | Pelikan |
|---|---|---|---|---|---|
| median | 66 | 71 | 88 | 70 | **64** |
| 99th percentile | **173** | 205 | 1078 | 197 | 181 |
| 99.9th percentile | **686** | 1316 | 4301 | 946 | 1463 |

Peak resident memory, MiB: 400k values of 256 B, of 1 KiB, and `evicting` with a limit of 256 MiB

| | oxicache | memcached | Valkey LRU | Pogocache | Pelikan |
|---|---|---|---|---|---|
| zipf-pipelined | **131** | 157 | 175 | 228 | 1444 |
| get-1k-pipelined | **426** | 463 | 525 | 505 | 1444 |
| evicting | **261** | 266 | 357 | 608 | 676 |

- oxicache answers the most and spends the least CPU in every shape at full load. Pogocache is next,
  at 1.1 to 2.6 times its CPU per request. With one request at a time the two are close, and their
  rounds overlap: in a single round after 7af5488 Pogocache was ahead in `set10-single`.
- At a rate all of them can carry there is little between four of the five: Pogocache's median CPU
  was the lowest. Single requests at full load are oxicache's weak spot: the lowest median latency,
  and the highest 99th percentile (6.2 ms against 4.6 to 5.6 ms for `get-single`).
- In `evicting` Pogocache held 608 MiB with a limit of 256, so its 29 % of GETs that hit, against 18
  to 20 % for the rest, come from more memory. Pelikan has some 450 MiB of buffers beside its cache.

### Hit ratio

`synthetic`, 32 MiB. The exact LRU is charged for keys and values alone, the servers for all they
store.

| | oxicache | memcached | Valkey LRU | Valkey LFU | Pogocache | Pelikan | Pelikan S3-FIFO | exact LRU |
|---|---|---|---|---|---|---|---|---|
| zipf | **81.9%** | 78.8% | 77.9% | 80.1% | 76.3% | 80.0% | 79.7% | 81.2% |
| onehit | **41.8%** | 35.8% | 34.4% | 39.0% | 32.7% | 39.1% | 35.4% | 36.6% |
| scan | 46.8% | 43.0% | 39.6% | **47.3%** | 40.0% | 42.5% | 46.8% | 39.9% |
| loop | 47.0% | 43.1% | 40.5% | 57.2% | 42.5% | 58.5% | **64.8%** | 39.9% |
| shift | **75.4%** | 70.3% | 75.0% | 51.1% | 70.5% | 65.7% | 37.6% | 75.5% |
| decay | **57.9%** | 56.9% | 55.1% | 54.0% | 53.0% | 57.2% | 40.5% | 57.4% |
| lfu | **26.8%** | 19.8% | 18.4% | 23.5% | 17.6% | 20.5% | 19.9% | 21.5% |
| burst | **59.3%** | 57.1% | 56.3% | 53.7% | 55.1% | 56.0% | 56.8% | 57.7% |
| burst2 | **69.1%** | 66.0% | 67.2% | 64.9% | 66.3% | 66.3% | 67.5% | 68.3% |
| queue | **59.3%** | 57.1% | 56.2% | 51.5% | 55.0% | 55.9% | 56.8% | 57.7% |
| turn | 43.4% | 44.4% | 46.0% | 36.8% | 45.1% | **53.6%** | 22.5% | 46.1% |
| busy | **66.4%** | 53.3% | 61.2% | 56.9% | 59.2% | 55.4% | 48.3% | 73.2% |

Production traces

| | oxicache | memcached | Valkey LRU | Valkey LFU | Pogocache | Pelikan | Pelikan S3-FIFO | exact LRU |
|---|---|---|---|---|---|---|---|---|
| Twitter 52, 32 MiB | **88.3%** | 85.9% | 87.6% | 87.8% | 86.5% | 86.9% | 87.3% | 89.0% |
| Twitter 52, 64 MiB | 89.9% | 89.2% | 89.9% | 89.9% | 89.3% | **90.0%** | 89.6% | 90.4% |
| Twitter 45, 32 MiB | **62.5%** | 61.7% | 62.1% | 62.4% | 60.9% | 56.8% | 59.7% | 63.5% |
| Twitter 45, 64 MiB | 63.9% | 63.4% | 63.9% | **64.2%** | 63.1% | 62.0% | 62.9% | 65.3% |
| Meta mc-1, 64 MiB | 85.6% | **87.3%** | 85.0% | 82.9% | 82.2% | 83.3% | 73.5% | 85.9% |
| Meta mc-1, 256 MiB | **90.7%** | 90.5% | 90.5% | 90.0% | 89.6% | 88.7% | 82.1% | 90.9% |
| Meta kv-202401-1, 64 MiB | 80.7% | **81.5%** | 80.0% | 78.5% | 78.3% | 79.9% | 73.1% | 81.0% |
| Meta kv-202401-1, 256 MiB | 87.0% | **87.3%** | 87.1% | 86.5% | 86.3% | 85.3% | 82.2% | 87.7% |
| Wikimedia text-0, 512 MiB | **20.4%** | 16.5% | 15.6% | 18.1% | 15.7% | 15.7% | 13.5% | 16.6% |
| Wikimedia text-0, 1 GiB | **27.0%** | 22.8% | 21.6% | 24.5% | 21.2% | 21.4% | 19.7% | 22.8% |

Production traces, of the bytes asked for

| | oxicache | memcached | Valkey LRU | Valkey LFU | Pogocache | Pelikan | Pelikan S3-FIFO | exact LRU |
|---|---|---|---|---|---|---|---|---|
| Twitter 52, 32 MiB | **88.4%** | 87.0% | 87.7% | 87.9% | 86.4% | 84.9% | 87.4% | 89.0% |
| Twitter 52, 64 MiB | **90.1%** | 89.5% | 90.0% | 90.0% | 89.4% | 89.3% | 89.9% | 90.6% |
| Twitter 45, 32 MiB | **64.7%** | 64.0% | 64.2% | 64.3% | 62.5% | 60.2% | 61.7% | 66.2% |
| Twitter 45, 64 MiB | 66.5% | 66.3% | 66.8% | **67.0%** | 65.7% | 65.1% | 66.3% | 68.7% |
| Meta mc-1, 64 MiB | **90.6%** | 89.0% | 89.8% | 87.4% | 86.7% | 84.8% | 73.1% | 91.0% |
| Meta mc-1, 256 MiB | **97.2%** | 96.7% | 96.9% | 96.6% | 95.7% | 94.3% | 83.9% | 97.4% |
| Meta kv-202401-1, 64 MiB | **84.9%** | 84.2% | 83.9% | 82.3% | 82.2% | 79.9% | 74.5% | 85.3% |
| Meta kv-202401-1, 256 MiB | **93.2%** | 93.0% | **93.2%** | 92.6% | 92.2% | 90.4% | 85.4% | 94.0% |
| Wikimedia text-0, 512 MiB | **29.3%** | 21.9% | 20.4% | 25.7% | 20.8% | 17.4% | 18.5% | 21.9% |
| Wikimedia text-0, 1 GiB | **38.2%** | 30.8% | 28.8% | 34.3% | 28.2% | 24.6% | 27.2% | 30.3% |

- oxicache keeps the most in 9 of the 12 synthetic traces, and in 5 of the 10 production rows.
- It loses `loop`, by 18 points to Pelikan's S3-FIFO, 12 to Pelikan and 10 to Valkey LFU, and `turn`, by 10 to
  Pelikan and by 1 to 3 to memcached, Pogocache and Valkey LRU: both read a set in a cycle that does
  not fit.
- memcached is ahead by 1.7 points on Meta mc-1 at 64 MiB and by 0.8 and 0.3 on kv-202401-1. Of
  the bytes, oxicache serves more in all three.
- Differences of 0.1 to 0.3 points are not worth ranking: one run each.
- Pogocache and Valkey went over the limit where values are large: on Wikimedia's at 512 MiB they
  peaked at 803 and 762 MiB, memcached and oxicache at 524.
- On Twitter 45, whose objects are 60 bytes, Pelikan refused 190,000 to 480,000 writes, out of 5M
  requests, and S3-FIFO 64,000 to 68,000.
  With the default 1 MiB segments it does better there at 32 MiB (58.5 % for 56.8 %), and S3-FIFO
  worse (59.1 % for 59.7 %).

Round 57 of `docs/performance.md` has what these tables do not show: where each server is loose with
its memory limit, TTLs and writes, and what the two limits on speed below do to the hit ratios.

### Hard mode

`hard.sh` sends the worst traffic we could think of, with values of random lengths up to 1 MB, to one server
that stays up for all of it. It is a test as well: every answer is checked, the server's memory is read every
millisecond, and the exit status is 1 if oxicache fails at anything. The patterns:

| | |
|---|---|
| `sizes` | lengths from 1 byte to 1 MB, all orders of magnitude alike |
| `flip` | all values tiny, then all of them large, and back, six times |
| `drift` | lengths creep up and down: no hole fits what comes next |
| `holes` | 15 of 16 entries are deleted, and the next are of another length |
| `expire` | everything expires at once, and nobody asks for it |
| `hot` | everybody writes and reads the same four keys |
| `scan` | a cycle a quarter longer than the cache |
| `once` | nothing is ever asked for again |
| `rude` | clients that send half a value, do not read their answers, or hang up |
| `stuck` | unfinished values that would come to half the limit |
| `storm` | several of these at once |

A server fails if an answer is wrong; if its memory passes the limit, what it took to start and 4 MiB (or 1/64)
at any moment; if it takes CPU time with nothing to do; if a client that asks for little waits over 500 ms; if it
keeps more and more once everything is deleted; or if it ends up holding a tenth (and 16 MiB) less than when it
was new.

Measured 2026-12-24 with 128 MiB, 64 connections and two rounds; three runs of oxicache, four of memcached and one
of oxicache before this test, which it did not pass (the end of `docs/performance.md` has what changed). Highest
peak in MiB, and GETs that hit:

| | oxicache | before | memcached | oxicache | before | memcached |
|---|---|---|---|---|---|---|
| `sizes` | 133 | 173 | 161 | 23% | 21% | 54% |
| `flip` | 133 | 237 | 161 | 31% | 31% | 16% |
| `drift` | 134 | 180 | 142 | 36% | 35% | 31% |
| `holes` | 135 | 185 | 142 | 55% | 37% | 33% |
| `expire` | 133 | 157 | 142 | – | – | – |
| `hot` | 58 | 67 | 142 | 100% | 100% | 100% |
| `scan` | 134 | 154 | 142 | 30% | 53% | 2% |
| `once` | 133 | 108 | 142 | – | – | – |
| `rude` | 133 | 211 | 143 | 13% | 80% | 82% |
| `stuck` | 133 | 201 | 143 | 26% | 88% | 79% |
| `storm` | 132 | 150 | 143 | 37% | 30% | 87% |

- memcached never gives memory back, so what `sizes` took shows in all rows after it. Its index and its buffers
  for connections are not in its limit. It ended up with room for 58 MiB of 1 KB values, of 104 when it was new:
  memory stays with the sizes it was first used for.
- It refused 25,000 writes a run ("out of memory"), most of them in `rude` and `stuck`. That
  is why it hits more there: what stays is small. oxicache refuses none, and entries make room for what clients
  have under way.
- 512 MiB peaked at 522 and 1 GiB at 1,038, with fewer writes for their size.
- One number to know: unfinished values and unread answers cannot be evicted. 200 clients that stop at 900 KB of a
  1 MB value take 172 MiB, and a server of 128 MiB came to 203 (258 before). It goes on serving meanwhile.

### What is not covered

- More CPUs, a network, and a generator on a machine of its own.
- Values of varied bytes and sizes in the load runs, TTLs, and TLS.
- The Twitter traces are the published 10 % sample of keys, and have reads only.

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
| Pelikan | 256 KiB segments where every object is small | it evicts by the segment. At 32 MiB they missed 0.279 of `shift` against 0.304 with the default 1 MiB, and 0.206 of `zipf` against 0.211. `PELIKAN_SEGMENT` sets another |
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
