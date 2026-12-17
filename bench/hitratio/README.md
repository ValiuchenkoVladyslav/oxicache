# hitratio

Benchmarks that compare oxicache with memcached: hit ratio on synthetic traces and on Twitter's production traces, and memory per record.

## Hit ratio

`run.sh` replays one deterministic key trace (GET each key, SET it on a miss, 200-byte values)
against `oxicache-server`, `memcached`, and an in-process exact LRU. `hitratio lib` runs
oxicache's engine in-process instead of over TCP.

```sh
cargo build --release -p oxicache-server
(cd bench/hitratio && cargo build --release)
bench/hitratio/run.sh 4000000            # the first four workloads; needs `memcached` on PATH
```

`run.sh` sizes oxicache and memcached to hold the same number of items (100k, measured by
filling each). `OXI_CAP`, `MC_MB` and `ITEMS` override the sizes; `ITEMS=0` skips the LRU.

| workload | trace |
|---|---|
| `zipf` | Zipf(0.99) over 1M keys |
| `onehit` | 50 % never-repeated keys mixed with Zipf(0.9) over 200k keys (miss-ratio floor 0.50) |
| `scan` | Zipf(0.9) over 200k keys, with a 150k-key one-off scan every 200k requests |
| `shift` | Zipf(0.8) over an 80k-key window that slides one key every 4 requests |
| `loop` | `scan`, but the scan reads the same 150k keys every time |
| `decay` | a key is born every 8 requests, popular when new and fading (Zipf(1.0) over age); 20 % never-repeated keys |
| `lfu` | Zipf(0.7) over 5M keys |
| `burst`, `burst2` | a new key or a Zipf(0.9) key with equal odds, as in `onehit`, and every new key is read back once / twice and never again, 2-9 / 2-18 requests after its write; new keys are 33 % / 25 % of requests |
| `queue` | the same, with every new key read once more, 500-5000 requests after its write |
| `turn` | Zipf(0.99) over 1M keys for 300k requests, then a set of new keys read in a cycle eight times; the set is 4.5k, 18k, 52k, 90k then 216k keys |
| `busy` | `turn`, with the Zipf requests going on while the set is read: one before each key of the cycle |

`run.sh` runs the first four by default; name others after the request count. `burst` and `burst2`
need the in-process backends (`lib`, `lru`), which replay the trace one request at a time: over
TCP a read that follows its write within a chunk would be sent before it.

Miss ratio, 4M measured requests after warm-up. The oxicache columns are the engine in-process
(`hitratio lib 28000000/1 <workload> 4000000`, and `33554432/4` for 32 MiB); memcached's are
from the run that introduced each trace's row and were not repeated for the last eight.

| workload | memcached 1.6.24, 100k items | oxicache, 100k items | exact LRU, 100k items | memcached, 32 MiB | oxicache, 32 MiB |
|---|---|---|---|---|---|
| zipf | 0.220 | 0.197 | 0.234 | 0.214 | 0.183 |
| onehit | 0.643 | 0.595 | 0.663 | 0.639 | 0.582 |
| scan | 0.575 | 0.551 | 0.606 | 0.565 | 0.512 |
| shift | 0.313 | 0.245 | 0.250 | 0.295 | 0.246 |
| loop | | 0.551 | 0.606 | | 0.512 |
| decay | | 0.424 | 0.457 | | 0.422 |
| lfu | | 0.753 | 0.828 | | 0.732 |
| burst | | 0.419 | 0.442 | | 0.407 |
| burst2 | | 0.317 | 0.332 | | 0.309 |
| queue | | 0.419 | 0.443 | | 0.407 |
| turn | | 0.566 | 0.550 | | 0.562 |
| busy | | 0.448 | 0.461 | | 0.322 |

oxicache's policy is CAR with its ghosts kept in the index's free slots; how it was chosen,
and what it scores at other sizes and shard counts, is in `docs/performance.md`, rounds 23
to 25. On `turn` the exact LRU is ahead of it at this size.

## Production traces (Twitter)

The traces above are synthetic. `twitter.sh` replays Twitter's production cache traces
([twitter/cache-trace](https://github.com/twitter/cache-trace), from "A large scale analysis of
hundreds of in-memory cache clusters at Twitter", OSDI '20: 54 Twemcache clusters, one week each,
with real key and value sizes) against `oxicache-server`, `memcached`, oxicache's engine
in-process (`lib`) and an exact LRU bounded by bytes (`lrub`).

```sh
cargo build --release -p oxicache-server
(cd bench/hitratio && cargo build --release)
bench/hitratio/twitter.sh fetch 52 50000000   # first 50M requests of cluster 52; needs curl and zstd
bench/hitratio/twitter.sh stat 52             # keys, footprint, compulsory miss ratio
bench/hitratio/twitter.sh run 52 64 256 1024  # cache sizes in MiB; needs memcached and nc
```

`fetch` streams a cluster's file from CMU's mirror and keeps only its first `lines` requests,
compressed, in `bench/hitratio/traces/` (ignored by git); the full files are 1-111 GB compressed.
`TW_SOURCE=sample` takes the 1M-request sample from the trace repository instead, which is only
good as a smoke test (its working sets are a few thousand keys). The trace repository suggests
clusters 52, 17, 18, 24, 44, 45 and 29 for miss-ratio work, and 12, 15, 31 and 37 as
write-heavy.

How a trace is replayed (`src/twitter.rs`):

- `get`/`gets` is a GET; a miss is filled with a SET of the value size the trace records, as
  the look-aside client that missed would. `FILL=0` applies only the trace's own writes. A GET
  recorded with value size 0 missed in production as well and is not filled.
- `set`, `add`, `replace`, `cas`, `append` and `prepend` are SETs of the recorded size (their
  conditions are dropped); `delete` is a DEL. `incr`/`decr` and keys over 250 bytes are skipped
  and counted.
- TTLs are ignored: a replay runs far faster than the week it records, so trace time and the
  servers' clocks cannot be matched.
- Over TCP, requests go in batches of GETs of distinct keys (then their fills) or of writes,
  cut so that every backend applies the trace in its exact order.
- Both servers get the same memory limit (`--capacity <MiB>M`, `-m <MiB>`); `run` prints the
  items each held and its RSS at the end, since the two count their limits differently
  (oxicache charges index and queue slots too, memcached only slab pages). The LRU line charges
  key + value bytes and nothing else, so it gets more out of the same budget than either server.
- Each line reports the miss ratio and the byte miss ratio of the measured GETs; `run` measures
  after a warm-up of the first fifth (`WARM`, `REQUESTS` override). The oxicache values are
  sized so that their MessagePack encoding, which is what the server stores, has the recorded
  length (±1 byte); memcached and `lib` store the recorded length.

`stat` gives what the sizes should be read against: the trace's footprint (distinct keys times
key + largest recorded value) and the miss ratio of an infinite cache. Sizes of about 1 % and
10 % of the footprint are the usual points of comparison.

## Memory per record

`mem.sh [MiB] [value sizes...]` gives both caches the same memory limit, fills them with unique
keys until they evict, and reports resident items and process RSS per item. The results are in
`docs/performance.md`, round 17.

Results for clusters 52, 24, 29, 44 and 45 against memcached are in `docs/performance.md`,
round 32. The throughput comparison with memcached (memtier_benchmark) is
`bench/memtier/compare.sh`.
