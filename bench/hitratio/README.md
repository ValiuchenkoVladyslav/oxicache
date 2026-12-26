# hitratio

Oxicache against Valkey, Pogocache and Pelikan as well is in [`bench/compare`](../compare/README.md),
which replays through the program here.

Benchmarks that compare oxicache with memcached: hit ratio on synthetic traces and on production traces from Twitter, Meta and Wikimedia, and memory per record.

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
The server also charges what its thread caches and free slab memory hold, so at the default
`OXI_CAP` it holds a little under the in-process `lib`'s 100k.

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
| `thrice` | `queue`, with one new key in ten read again, 50k-400k requests after its write |
| `turn` | Zipf(0.99) over 1M keys for 300k requests, then a set of new keys read in a cycle eight times; the set is 4.5k, 18k, 52k, 90k then 216k keys |
| `busy` | `turn`, with the Zipf requests going on while the set is read: one before each key of the cycle |

`run.sh` runs the first four by default; name others after the request count. Over TCP the trace
goes in batches that end where a key repeats, so a read that follows its write is sent after it.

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

## The checks CI runs

| | what it replays | expects |
|---|---|---|
| `hitratio check` | the thirteen workloads above, 200-byte values | `expected.txt` |
| `hitratio check large` | the same with values of many sizes, up to 4 MiB | `expected-large.txt` |
| `hitratio check traces` | 66 production traces: Twitter's 54 clusters, Meta's, Wikimedia's, Tencent's | `expected-traces.txt` |

`hitratio check` replays all thirteen workloads against the in-process engine at both sizes of the
table above (4M requests each, the mean of three hash seeds), and with the server's background
maintenance at 8 MB and 128 MiB, three of them at 32 MiB too, and fails if a hit ratio is not the one in
`expected.txt`. Then it builds `oxicache-server` and replays `shift` against it at 32 MiB, two minutes
at 40,000 requests a second, which has to reach a floor. It needs no memcached:

```sh
cd bench/hitratio
cargo run --release -- check          # compare
cargo run --release -- check update   # write what was measured to expected.txt, but for the floor
```

The engine's key hashes are seeded at random in production. Here they follow from `HASH_SEED`
(1 unless set), so a `lib` run repeats exactly, to the hit, and any other number fails, a higher one
too. A change of the hash or of the order of the slots moves most rows by up to 0.1 points, as another
seed does, for no better or worse: `check update` writes that down, and the change shows in the diff.
The maintenance leaves out the process's peak memory for a cache with a hash seed: that is the kernel's
to say, and moved two rows by up to 0.11 points from one run to the next on GitHub's machines.

A change that raises hit ratios should be committed with the updated file, so that they stay
there. One that lowers a row is not taken, whatever it wins elsewhere. The check
sees the eviction policy, what an entry is charged, and in the rows with an `@` what the background
thread takes off the budget for memory that the slab holds idle, but not what it takes off for the
process's peak, nor what making room under the memory ceiling evicts. The floor is for those two:
how much memory is resident differs from run to run, but `shift` comes out at 75.45 % every time, so
that a loss of 0.15 points on it fails. The other workloads have none: from run to run and machine to
machine they differ by about as much as such a loss costs them.

`check large` gives each key a value of its own length: with `+few` one key in a hundred has one of
64 KiB to 4 MiB and the others have 200 bytes, with `+mixed` they are from 128 bytes to 1 MiB, each
power of two as often as another. In small caches of many shards such values are larger than a
shard's share, and what is done about them is what these rows see and the others do not: one version
that kept large values had up to 21 points fewer hits, and `check` was content with it. Each row has
the share of the requests that hit and the share of the bytes: to keep a large value may cost many
small ones, or the other way round.

`check traces` replays the first requests of each trace of `traces.txt`, a fifth of them as warm-up,
Twitter's and Meta's with about 1 % and 10 % of their footprint as the capacity. `traces.sh` fetches them
(660 MB in all, half a minute) and compares them with the checksums in the list. It needs `zstd` and
`curl`, and the check 12 GB of memory for the CDN's, whose values are up to 64 MiB:

```sh
bench/hitratio/traces.sh             # from the repo root
cd bench/hitratio
cargo run --release -- check traces
```

`check large update` and `check traces update` write what was measured, as `check update` does, and the
same goes for them: a change that lowers a row is not taken.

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

How a trace is replayed (`src/trace.rs`; the three formats are read by `src/format.rs`):

- `get`/`gets` is a GET; a miss is filled with a SET of the value size the trace records, as
  the look-aside client that missed would. `FILL=0` applies only the trace's own writes. A GET
  recorded with value size 0 missed in production as well and is not filled.
- `set`, `add`, `replace`, `cas`, `append` and `prepend` are SETs of the recorded size (their
  conditions are dropped); `delete` is a DEL. `incr`/`decr` and keys over 250 bytes are skipped
  and counted.
- A line that stands for several requests (Meta's `op_count`) is replayed as that many.
- `MAX_VALUE=<bytes>` makes every backend refuse larger values, as memcached refuses items over
  its `-I` (1 MiB by default): a GET of one is not filled, and a SET of one deletes the key, as
  memcached does. Unset, only memcached refuses them; `wiki.sh` sets it to 1000000.
- TTLs are ignored: a replay runs far faster than the week it records, so trace time and the
  servers' clocks cannot be matched.
- Over TCP, requests go in batches of GETs of distinct keys (then their fills) or of writes,
  cut so that every backend applies the trace in its exact order.
- `RATE=<requests/s>` holds the replay back, for servers whose eviction runs on a clock, and
  `PACE_PID` with `PACE_LIMIT` for one that checks its memory limit on a timer (`src/pace.rs`).
- Both servers get the same memory limit (`--capacity <MiB>M`, `-m <MiB>`); `run` prints the
  items each held and its RSS at the end, since the two count their limits differently
  (oxicache charges index and queue slots too, memcached only slab pages). The LRU line charges
  key + value bytes and nothing else, so it gets more out of the same budget than either server.
- The server fits all the memory its entries hold into its limit (slab memory no entry is in,
  memory retired and not freed yet; `Cache::rebalance`, `docs/performance.md` rounds 37 and 38),
  as memcached fits its slab pages. `lib` runs no background thread, so it charges live entries
  only and holds a little more than the server at the same size. `MAINT=<n>` makes it do what the
  server's thread does, every `n` requests (the server does it every quarter of a second, which
  is some 1,000 to 5,000 requests of these replays): a few seconds instead of minutes, for
  comparing changes to the slab. It is not the server's number: the server also makes room for
  its request buffers, and here the process is the replay itself.
- Each line reports the miss ratio and the byte miss ratio of the measured GETs; `run` measures
  after a warm-up of the first fifth (`WARM`, `REQUESTS` override). The oxicache values are
  sized so that their MessagePack encoding, which is what the server stores, has the recorded
  length (±1 byte); memcached and `lib` store the recorded length.

`stat` gives what the sizes should be read against: the trace's footprint (distinct keys times
key + largest recorded value) and the miss ratio of an infinite cache. Sizes of about 1 % and
10 % of the footprint are the usual points of comparison.

The scripts share `fetch_prefix`, `find_trace` and `trace_run` from `common.sh`. The
binary takes the format as its workload: `hitratio <backend> <size> twitter|meta|wiki|oracle
<lines> [warm-up lines]` and `hitratio footprint twitter|meta|wiki|oracle`, with the trace on stdin.

CMU's mirror is not always up. `oracle.sh` takes the same clusters from libCacheSim's bucket, a
tenth of their keys each, with the same `fetch`, `stat` and `run`. That format records no
operations, so writes are replayed as GETs, and 64-bit ids instead of keys. It has traces of Meta's
CDN (`cdn-reag`, `cdn-rnha`, `cdn-rprn`) and of Tencent's photo store (`photo-1`, `photo-2`) as well.

## Production traces (Meta)

`meta.sh` replays Meta's memcache and KV cache traces, which Meta publishes with CacheLib in a
public S3 bucket (`s3://cachelib-workload-sharing/pub`, browsable over HTTPS). They record real
key and value sizes and real operations, like Twitter's.

```sh
bench/hitratio/meta.sh fetch mc-1 20000000   # first 20M rows of the 2024-08-01 memcache trace
bench/hitratio/meta.sh stat mc-1             # adds the miss ratio the trace saw in production
bench/hitratio/meta.sh run mc-1 16 64 256
```

| trace | source | size |
|---|---|---|
| `mc-1` .. `mc-5` | `memcache/08_07_2024-Intel/2024-08-0N.csv`, one day each | ~3.9 GB, ~57M rows |
| `kv-202401-1` .. `5` | `kvcache/202401/kvcache_traces_N.csv` | ~10.5 GB |
| `kv-202210-1` .. `5`, `kv-202206-1` .. `5` | `kvcache/2022{10,06}/kvcache_traces_N.csv` | 4.7-6.7 GB |
| `flat-1` .. `4` | `kvcache/Flat_202312/flat_kvcache_0N.csv` | 25-30 GB |

- The CSV has a header, and the releases order their columns differently; the replay finds
  `key`, `op`, `size`, `op_count` and `key_size` by name.
- `GET` and `GET_LEASE` are GETs, `SET` and `SET_LEASE` SETs, `DELETE` a DEL. Leases are not
  modelled.
- A row stands for `op_count` identical requests (one in five rows has more than one), so `fetch`,
  `WARM` and `REQUESTS` count rows and the results count requests.
- Keys are 16-character hashes; each is padded with `0`s to its recorded `key_size` (64 B on
  average), as CacheLib's own replayer pads it, so keys take their real room.
- A GET of size 0 missed in production; as with Twitter's, it is not filled.
- The 2024 releases record `cache_hits` per row; `stat` turns them into the miss ratio
  production saw for the same requests (0.188 on `mc-1`), from a cache sized for the whole
  fleet's traffic.
- The traces are sampled by key (Meta's replay configs amplify them about 100x), so each
  key's sequence of requests is whole but the footprint is a fraction of production's. The
  first 2M rows of `mc-1`: 3.5M requests, 384k keys, 573 MiB, 1.6 KB per object, compulsory
  miss ratio 0.096.
- memcached gives each slab class it uses at least one 1 MiB page, whatever `-m` says, and
  Meta's value sizes touch about 40 classes: below about 128 MiB it holds more than its limit.
- A run over TCP is slow: about 3 minutes per size for 2M rows (the in-process lines take 2 s).
  Rows with `op_count` above 1 cut the replay's batches short.

## Production traces (Wikimedia CDN)

`wiki.sh` replays Wikimedia's CDN traces (2019, [analytics.wikimedia.org/published/datasets/caching](https://analytics.wikimedia.org/published/datasets/caching/2019/README.html)):
21 days of requests to the image caches (`upload-0` .. `upload-20`) and 21 to the page caches
(`text-0` .. `text-20`), one day per file. Unlike the two key-value traces, this is a CDN:
objects are large (26-44 KB per request on average, some over 100 MB), and it is a
trace many published eviction policies were measured on (LRB, NSDI '20, among them).

```sh
bench/hitratio/wiki.sh fetch text-0 20000000
bench/hitratio/wiki.sh stat text-0
bench/hitratio/wiki.sh run text-0 256 1024 4096
```

- Every request is a GET of the hashed URL; a miss is filled with the response size. There are
  no writes and no deletes.
- The hash is 32 bits, so a few objects share a key, the same in every backend.
- `wiki.sh` sets `MAX_VALUE=1000000`, under memcached's 1 MiB item limit, so the 0.5 % of
  requests for larger objects are misses in every backend, not just memcached. With a larger
  `MAX_VALUE`, give memcached `MC_OPTS="-I <size>"` too.
- Footprints are tens of GB: the first 2M requests of `text-0` are 877k objects, 21 GiB;
  of `upload-0`, 1.0M objects, 29 GiB. Each backend holds its own copy of the cache, and four
  run at once, so the largest size a machine can run is about a quarter of its memory.
- Over TCP every hit sends its value back, so a run moves tens of GB per backend; the in-process
  `lib` and `lrub` lines are much faster.

## Memory per record

`mem.sh [MiB] [value sizes...]` gives both caches the same memory limit, fills them with unique
keys until they evict, and reports resident items and process RSS per item. The results are in
`docs/performance.md`, round 17.

Results for Twitter's clusters 52, 24, 29, 44 and 45 against memcached are in
`docs/performance.md`, round 32; first results on Meta's and Wikimedia's traces, round 35. The throughput comparison with memcached (memtier_benchmark) is
`bench/memtier/compare.sh`.
