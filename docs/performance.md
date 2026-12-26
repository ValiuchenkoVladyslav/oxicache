# Performance notes

All numbers: 12-thread (6-core SMT) Ryzen 5 5600H, loopback, release + fat LTO, quiet
machine. The bench client runs on the same box and is itself the throughput limiter, so
**server CPU per request** (utime+stime / requests) is the metric that reflects server
changes; req/s is reported for context.

## Allocator evaluation

Measured 2026-08-25. `oxicache-cli bench --seconds 6`, 512 MiB capacity, 100k-key space, best of 2 runs.
Server RSS sampled at the end of each run.

| profile | system (glibc 2.41) | mimalloc 0.1.52 | delta |
|---|---|---|---|
| 10 % writes, 128 B values, batch 16 | 128k req/s, 243 MB | 135k req/s, 320 MB | +5 % ops, +30 % RSS |
| 50 % writes, 1 KiB values, batch 16 | 41k req/s, 410 MB | 39k req/s, 550 MB | −5 % ops, +33 % RSS |
| 90 % writes, 4 KiB values, batch 8, 12×32 in flight | 16.5k req/s, 640 MB | 11k req/s, 1.3 GB | −35 % ops, +100 % RSS |

`perf` on the read-heavy profile: ~12 % of server CPU in glibc `malloc`/`free`, the rest in
the request closure, QUIC packet processing, AES-GCM and `memmove`/`memcmp`. The allocator is
not the bottleneck, so a different one has little to win.

## Decision

Keep the system allocator. mimalloc was carried as an opt-in feature for a while and has
since been removed: ~5 % throughput on small-value, read-heavy loads did not justify the
+30 % RSS and the extra build configuration.

## Arenas

A bump arena does not fit the value store: eviction frees individual entries in an order
unrelated to insertion, which bump/region allocators cannot do. Reducing allocations per
operation does fit, and was applied instead:

- key and value of a `set` entry share one allocation (3 → 2 mallocs per entry; the map's
  key object is replaced on overwrite so the old buffer is not pinned);
- request bodies are pre-sized from `content-length` (no regrowth copies);
- `get` responses are encoded into a single exactly-sized buffer.

A size-class slab store (memcached style) would be the next step if allocator time grows;
mimalloc is already that design internally and did not help here.

## Transport experiments (2026-08-25)

| change | 8–12 conns | 64 conns × 2 in flight | decision |
|---|---|---|---|
| zero-copy single-chunk request body + streaming `get` encoder | noise-level; −27 % CPU/req on 4 KiB writes | — | kept |
| one quinn endpoint per CPU via `SO_REUSEPORT` (`--endpoints`) | noise-level | +8 % req/s (106k → 114k) | kept, default = CPUs |
| 8 MiB stream / 256 MiB connection windows, 4 MiB datagram buffer | −2…−5 % | — | rejected |

## Request handling (2026-08-25)

| change | 8×16, 128 B, 10 % w | 8×16, 1 KiB, 50 % w | 12×32, 4 KiB, 90 % w | 64×2, 128 B, 10 % w | decision |
|---|---|---|---|---|---|
| baseline (task per request) | 40 µs | 141 µs | 426 µs | 48 µs | |
| handle requests inline on the connection task | 32 µs | 122 µs | 291 µs | 44 µs | **default** |
| + thread-per-core runtimes (`--per-core`) | 31 µs | 113 µs | 266 µs | 45 µs | opt-in |
| skip `Arc<Entry>` clone on hits | — | — | — | 48 µs | rejected |
| MTU discovery ceiling 9000 / 65000 | — | — | — | 48 µs | rejected |
| QUIC ACK-frequency extension | — | — | — | 48 µs | rejected |

Why inline wins: all streams of a connection serialise on quinn's connection lock, so a task
per request buys no parallelism, only task allocation, cross-thread wakeups and contention.
The trade is head-of-line blocking inside one connection while a large body is read; the
4 KiB × 8 × 32-in-flight profile shows it still comes out well ahead.

Where the remaining CPU goes (perf, read-heavy profile): ~30 % kernel UDP I/O, the rest is
quinn packet processing, AES-GCM, memcpy and glibc malloc; the cache engine itself is ~7 %
and is bound by three cache misses per lookup (hashbrown control bytes, bucket, entry).

## Rejected after measurement (2026-08-25, final round)

| change | result | decision |
|---|---|---|
| `-C target-cpu=native` build | 33/122/296 µs vs 34/118/286 µs — noise | rejected (ring already dispatches on CPU features) |
| client: prebuilt `Uri`s, no `content-length` header | 135k vs 135k req/s, server 34 µs both | rejected |

## Where it stands

Per-request server CPU on the read-heavy 8×16 profile went from 40 µs to 34 µs over the
optimisation loop (−15 %), and from 426 µs to 286 µs (−33 %) on the 4 KiB write-heavy profile.
The remaining profile is transport-bound: kernel UDP I/O (~30 %), quinn packet
processing, AES-GCM and h3 framing. Further gains would need changes below this project
(quinn/h3 internals, io_uring UDP, or dropping HTTP/3 for raw QUIC streams).

## Transport switch: HTTP/3 → framed TCP (2026-08-25)

Same profiles, same box, same client bench; server CPU per request and req/s:

| profile | HTTP/3 (quinn + h3) | TCP frames | TCP `--per-core` |
|---|---|---|---|
| 8×16, 128 B, 10 % writes | 34 µs, 137k req/s | **11 µs**, 329k req/s | 11 µs, 319k req/s |
| 8×16, 1 KiB, 50 % writes | 118 µs, 43k req/s | 62 µs, 76k req/s | **49 µs**, 81k req/s |
| 12×32, 4 KiB, 90 % writes | 286 µs, 19k req/s | 152 µs, 33k req/s | **130 µs**, 35k req/s |
| 64×2, 128 B, 10 % writes | 44 µs, 115k req/s | **15 µs**, 242k req/s | 17 µs, 247k req/s |

The entire HTTP/3 stack (QUIC packetisation, AES-GCM, ACK handling, h3/qpack framing) was
~70 % of server CPU; plain TCP with a 5-byte frame header removes it. Pipelined requests are
answered in order and the response buffer is flushed only when the reader has no more
buffered input, so a burst of pipelined requests costs one `write` syscall. `--per-core`
is now a clear win on write-heavy pipelined loads (−20 % CPU) and neutral elsewhere.

## Index and allocation work after the TCP switch (2026-08-25)

See docs/hashmap-bench.md, round 3, for the per-step numbers. Net effect on the four
profiles (server CPU/req, req/s):

| profile | after TCP switch | now (dashmap + ThinArc + prefetch) |
|---|---|---|
| 8×16, 128 B, 10 % writes | 11 µs, 329k | **7 µs, 421k** |
| 8×16, 1 KiB, 50 % writes | 62 µs, 76k | **39 µs, 126k** |
| 12×32, 4 KiB, 90 % writes | 152 µs, 33k | **133 µs, 40k** |
| 64×2, 128 B, 10 % writes | 15 µs, 242k | **10 µs, 280k** |

mimalloc re-measured here: −8 % CPU on the first two profiles and at 64 connections, but
+17 % on the 4 KiB write-heavy profile and +30 % RSS on all of them; since removed.

## Round 4: copies, allocator behaviour, client (2026-08-25)

Server-side, from `perf` after the index work: `dispatch` (the lookups themselves, memory
latency) plus `memmove` of values and glibc malloc.

| change | result | decision |
|---|---|---|
| server: zero-copy request bodies (slices of the read buffer), vectored response writes | noise-level | kept (needed for the next row) |
| server: `get` responses reference cache entries for values ≥ 1 KiB (`writev` reads them in place) | 1 KiB 50/50: 39 → 35 µs; 4 KiB writes: 129 → 122 µs | kept |
| `mallopt` trim/mmap/top-pad tuning (glibc only) | client page faults 88k → 4.5k per 5 s run; server 35 → 34 µs | kept |
| shared `FrameReader`/`FrameWriter` in `oxicache-wire`, used by the client too | client CPU/req: 10.2 → 7.8 µs (read-heavy), 13.8 → 12.2 (64 conns), 15.5 → 16 (1 KiB) | kept |
| client: zero-copy response bodies shared across tasks | contended refcounts, no gain | copies each body out instead |
| `FrameWriter` growing its buffer past 64 KiB | crossed glibc's mmap threshold: every flush faulted fresh pages | bounded at 64 KiB, spills to piece list |

Measuring note: the bench client and server share the box, so a cheaper client shifts the
loopback equilibrium (fewer requests per server read → more syscalls per request on the
server). Compare server CPU/req only across runs with the same client, and prefer
`perf stat` task-clock over shell `time` for client CPU.

### Current numbers (server CPU/req, req/s)

| profile | default | `--per-core` |
|---|---|---|
| 8×16, 128 B, 10 % writes | 7 µs, 451k | 7 µs, 474k |
| 8×16, 1 KiB, 50 % writes | 38 µs, 131k | **27 µs**, 136k |
| 12×32, 4 KiB, 90 % writes | 129 µs, 41k | 123 µs, 41k |
| 64×2, 128 B, 10 % writes | 11 µs, 291k | 13 µs, 308k |

From the HTTP/3 starting point (34 / 118 / 286 / 44 µs): **−80 % / −68…−77 % / −57 % / −75 %**
server CPU per request.

## Round 5: memory-latency and buffer experiments (2026-08-25)

Same method (min of 3 alternating runs, server utime+stime from `/proc`, client task-clock
from `perf stat`). Kernel share of server CPU: 2.4 of 7.8 µs (8×16, 128 B), 14.4 of 38 µs
(1 KiB 50/50; 11.6 of 32 with `--per-core`), 61 of 130 µs (4 KiB writes) — genuine loopback
TCP work, not runtime wakeups.

| change | result | decision |
|---|---|---|
| server: lookup-and-prefetch pass over all keys of a GET/SET before the real pass (no refcount touch in pass 1) | small 7.8 vs 7.8 µs, 1 KiB 37.7 vs 38.0 µs | rejected (noise) |
| server: 256 KiB read buffer | 1 KiB 38 → 53 µs, 4 KiB 130 → 163 µs (user time too: a bigger `BytesMut` cannot be reused in place while zero-copy bodies are alive) | rejected |
| server: 32 KiB read buffer | noise on all profiles | rejected |
| server: `Key` inline 30 → 22 bytes so a bucket is 32 B and never straddles two lines | 1 KiB −0.3…−1.5 µs, small +0…+1 µs | rejected (noise) |
| bench client: key space as one contiguous buffer with fixed stride | client CPU/req 7.8 → 6.7 µs (small), 12.2 → 11.4 (64 conns); +5…10 % req/s; server neutral | kept |

`perf annotate` on `dispatch` (1 KiB profile) puts the samples on the refcount bump of a
GET hit (24 %), bucket key-tag checks (28 %), the `live.swap` of the overwritten entry (17 %)
and the shard mutex/queue state (13 %), i.e. memory latency; but prefetching those lines a
pass earlier did not move the total, so the remaining user time is bounded by the
DRAM-resident working set (100k × ~1.2 KiB ≫ L3) plus glibc's non-tcache path for
chunks over 1032 bytes (`unlink_chunk` + `_int_malloc` ≈ 20 % of user time on 1 KiB values).

## Hasher check (2026-08-26)

`rustc-hash` (FxHash) vs `foldhash::fast` for the index and shard selection, same client,
alternating min-of-3: 7.2 vs 7.2 µs/req (497k vs 496k req/s) read-heavy, 38.2 vs 38.4 µs on
1 KiB 50/50 — identical. Hashing a 14-byte key is a few nanoseconds either way; the lookup
cost is the memory latency after the hash. foldhash stays (seeded, HashDoS-resistant).

`rapidhash::fast` 4.5 (the in-memory flavour: no avalanche, sponge mixing) vs `foldhash::fast`,
after round 7: read-heavy 4.38 vs 4.24 µs (pairs split 3/4), 1 KiB 21.9 vs 22.1, 64 conns
4.96 vs 4.94 — noise. Isolated, on the bench's 14-byte keys: foldhash 1.35 ns/key,
rapidhash fast 1.28, rapidhash quality 2.21; a 16-key request differs by ~1 ns of ~4,250.
Adopted anyway (marginally faster, same seeded HashDoS resistance, `quality` flavour
available behind the same API); foldhash removed.

## Round 6: cuckoo index (2026-08-26)

Replaced dashmap with a per-shard cuckoo hash index (`crates/core/src/table.rs`):
eight 8-byte slots per 64-byte bucket, slot = 16-bit tag | 48-bit entry pointer, two
candidate buckets per key computable from the hash, lock-free readers under a
crossbeam-epoch pin taken once per batch, single writer under the existing shard mutex,
copy-before-clear displacement. The lookup chain shrinks from control bytes → bucket → entry
to bucket → entry, and a batch prefetches every key's two buckets up front.

Server CPU per request, user / sys, min of 3 alternating runs, same client binary:

| profile | dashmap (user / sys) | cuckoo (user / sys) | user delta |
|---|---|---|---|
| 8×16, 128 B, 10 % writes | 7.1 total | 6.1 total | **−14 %** (498k → 508k req/s) |
| 8×16, 1 KiB, 50 % writes | 23.8 / 14.2 | 19.8 / 20.0 | **−17 %** (132k → 144k req/s) |
| 12×32, 4 KiB, 90 % writes | 67.6 / 61.9 | 50.4 / 91.0 | **−25 %** (41k → 42k req/s) |
| 64×2, 128 B, 10 % writes | 10.8 total | 10.1 total | −6 % |

The sys-time increase on the write profiles is the loopback batching effect (a faster
server receives smaller pipelined bursts, so more syscalls per request); user time, which
is what the index change affects, fell on every profile. `set` pins the epoch once per
request (`Cache::set_many`). Memory is unchanged (±2 % RSS).

What remains on the write path (perf, 4 KiB writes): memmove of values 39 %, `Table::find`
18 % (the existence check on insert dereferences the entry to compare keys), dead-entry
compaction 8 %, glibc large-chunk malloc/free ~15 %.

## Round 7: data-structure and code review (2026-08-26)

A pass over every hot path looking for better-fitting structures and plain code waste.
Harness change: each run is preceded by a 2 s warm-up, so on the write profiles every set
is a replacement (the earlier numbers included the cheap cache-filling phase). Baselines
below are the round-6 binary under this harness.

| change | measurement (user / sys µs per request, min of 3 alternating) | verdict |
|---|---|---|
| **fix:** reclaim retired entries after each write batch (`Guard::flush`). crossbeam-epoch collects only every 128 pins and at most 8 bags then; a SET batch retires 16 entries per pin, so garbage was produced ~4× faster than freed | 4 KiB writes: RSS 0.9 → **6 GB** in 8 s with a 1 GB budget before; 0.7 GB flat after. Page faults 650k → 8k per 3 s. Total CPU/req −9 %; user rises (82 → 150) because frees now actually happen | kept (bug) |
| own thin entry allocation (header: refcount, len, meta = 64 B; value follows) instead of `triomphe::ThinArc`, values ≥ 1 KiB copied with AVX non-temporal stores | 4 KiB writes: user 154 → 101, sys 127 → 100, +22 % req/s; 1 KiB 50/50: user 27.3 → 22.0, +20 % req/s; 128 B profiles unchanged. Microbench: memcpy into cold scattered 4 KiB chunks 3.6 GB/s vs 11 GB/s streaming | kept |
| borrow request bodies from the read buffer; validated borrowed `Keys`/`Entries` iterators in `oxicache-wire` (no `Vec<Bytes>`, no refcount inc/dec per key) | read-heavy: user 4.26 → 4.08 (−4 %, every pair); 1 KiB neutral | kept |
| branchless tag-match mask over the whole bucket in `Table::find` | read-heavy: 4.31 → 4.19 (−3 %, 7/7 pairs); 1 KiB: 21.9 → 20.5 (−6 %) | kept |
| dead-entry compaction with software prefetch lookahead instead of `VecDeque::retain` | 1 KiB: 27.0 → 25.8 (−5 %, every pair); eviction profile neutral | kept |
| DEL: one epoch pin per request (`Cache::del_many`), flags written straight into the frame | not separately measured (DEL is absent from the bench profiles); removes a pin, a lock cycle and a `Vec` per request | kept |
| 256 KiB read buffer (retried now that bodies are borrowed) | worse on all three profiles (+5…+10 % user) | rejected |
| mimalloc (re-measured now that frees actually run) | 4 KiB writes: user −8 %, sys +11 %, total equal | rejected (feature since removed) |
| `GLIBC_TUNABLES` non-temporal threshold 2 KiB / `malloc.hugetlb=1` | no change (glibc only streams copies ≥ 2 pages; THP no effect) | rejected |
| `get_many` scratch lists: smallvec (current) vs plain `Vec::with_capacity` vs `tinyvec::TinyVec` | read-heavy user: 4.38 vs 4.36 (Vec, equal) vs 4.40 (tinyvec, +5 % in every pair: it zero-initialises the whole inline array and needs `Default` elements); arrayvec has no spill and batches are unbounded | switched to `Vec` (equal cost — +366 instructions/req for two tcache malloc/free pairs, ~25 ns — one dependency fewer) |
| `hash` compare before key compare, merging small `put_slice`s | not pursued: single-cycle work next to a 100 ns miss | — |

Net, round-6 binary vs now, same client, warm cache (user / sys µs per request, req/s):

| profile | before | after |
|---|---|---|
| 8×16, 128 B, 10 % writes | 4.50 / 2.06, 467k | **4.25 / 1.99**, 476k |
| 8×16, 1 KiB, 50 % writes | 22.4 / 22.1, 126k | **20.6 / 12.0**, 142k (total −27 %) |
| 12×32, 4 KiB, 90 % writes | 82.8 / 223.6, 19.8k (leaking) | **101.7 / 102.3**, 22.6k (total −33 %, memory bounded) |
| 64×2, 128 B, 10 % writes | 5.16 / 5.57, 277k | 4.95 / 5.52, 284k |
| 8×16, 128 B, 50 % writes, 1M keys, `--capacity 32M` (evicting) | 9.60 / 5.04, 325k | 10.04 / 3.81, 328k |

The eviction profile pays ~0.4 µs user per write request for the per-batch collection
(`try_advance` scans every registered thread); that is the price of bounded memory.

What remains on the write path (4 KiB): the value copy is now DRAM-write-bandwidth bound
(~6 µs of 64 KiB per request), `Table::find` on insert (~13 %), glibc `_int_malloc` /
`unlink_chunk` for chunks above the tcache limit (~12 %), and the read buffer's realloc
copy for frames larger than 64 KiB (~8 %).

## Round 8: entry line fetch on GET (2026-08-26)

`perf` on the read-heavy profile put 51 % of user time in `Table::find`, 84 % of that on
the first load of the entry header, i.e. the DRAM miss per hit; `perf stat` showed IPC 0.57
and two dTLB misses per key. The miss itself is inherent (a hit must read the entry), but it
was paid in two dependent stages: `find` missed on the header, and `Entry::prefetch` read
`len` from it before it could request the value lines.

| change | 8×16, 128 B, 10 % w (user) | 1 KiB 50/50 | 4 KiB 90 % w | verdict |
|---|---|---|---|---|
| second pass prefetching the header of tag-matching entries (from slot words) | noise | — | — | the OoO core already overlaps the header misses |
| same pass prefetching header + first two value lines | 4.35 → 3.72 (−16 %, every pair) | — | — | kept |
| + 64-byte-aligned entry allocations (192 B entry: 3 lines instead of 4 in 3 of 4 cases) | → 3.41 (−22 % cumulative) | | +2…+3 % (glibc `memalign`) | kept for values < 1 KiB only; 4 KiB neutral |
| `touch()` disabled (diagnostic) | no change | | | hit-marker stores cost nothing |
| `GLIBC_TUNABLES=glibc.malloc.hugetlb=1` | −2 % | | | not adopted (THP pages never materialised) |

Net, same client: read-heavy 4.4 → **3.4 µs** user; 1 KiB 50/50 22–24 → **20.5–21.2**
(5 of 6 pairs); 4 KiB writes neutral.

Next: a size-class slab for entries backed by an `MADV_HUGEPAGE` region — alignment for
free at every size, no glibc `malloc`/`free` (~8 %), and the TLB misses gone.

## Round 9: review fixes and false sharing (2026-08-29)

A full-tree review (bugs, performance, and a separate pass over cache-line layout).
Same harness as round 7 (2 s warm-up, 6 s runs, min of 3 alternating). Baseline is the
round-8 binary re-measured today; the client bench itself is faster than in round 7, so
absolute numbers are lower across the board.

| change | measurement (user / sys µs per request) | verdict |
|---|---|---|
| **fixes** (no perf intent): cap keys/entries per request at 65 536 (a 64 MiB body of empty keys pre-allocated ~800 MB of scratch); grow the read buffer geometrically instead of reserving a frame's claimed length up front; 4 KiB frame limit before authentication; back off 50 ms after a failed `accept` (fd exhaustion spun a worker); reject a SET whose entry cannot fit its shard instead of evicting the whole shard; replace before evicting so overwriting at full capacity does not also evict `cost` bytes of neighbours; drain connections for up to 2 s on Ctrl-C; `M_MMAP_THRESHOLD` 32 MiB (glibc silently rejected 64 MiB); client reports `ResponseTooLarge` instead of `Closed` | neutral on every profile | kept |
| tag from hash bits 32..48 instead of the top 16 (the shard selector uses the top bits, so a 16-shard table had 12 usable tag bits) | neutral on A, B and D: the tag false-positive rate is already ~1/4096 per slot | rejected (no measured win) |
| `Shard` and `Index` layout: reader-hot `table`/`moving` on their own 128-byte line, `len`/`kick_seed`/mutex/queues after it; `#[repr(align(128))]` on `Shard` (stride was 216 B, so half the shards' write counters shared a line with the next shard's reader words); `#[repr(align(64))]` on `Table` | eviction profile 11.5 → 11.2 (6/6 pairs); read-heavy −2 %; 1 KiB 50/50 neutral | kept |
| flush retired entries to the epoch collector on a threshold instead of after every batch: every batch (`Guard::flush` → `try_advance` scans every thread + global queue CAS) | 4 KiB 90 % writes: 53.2 → 46.2 (−13 %). But with a plain threshold the 128 B eviction profile got slower the larger the threshold (32 entries +2 %, 256 entries +7 %), and 1 MiB of 128 B entries between flushes leaked (2.6 GB on a 32 MiB budget: a flush reclaims at most 8 bags of 64 entries) | reworked below |
| same, size-split: small entries (< 1 KiB value) flush at once — their chunks are still cache-hot when freed and the next allocation reuses them warm; large ones batch up to 256 entries / 1 MiB per thread | 4 KiB writes 53.1 → **46.2** (−13 %); 1 KiB 50/50 20.9 → **18.6** (−11 %); eviction profile and read-heavy neutral; RSS bounded over 14 s on both write profiles | kept |

Net, round-8 binary vs now, same client (user / sys µs per request, req/s):

| profile | before | after |
|---|---|---|
| 8×16, 128 B, 10 % writes | 3.17 / 2.13, 500k | 3.17 / 2.08, 501k |
| 8×16, 1 KiB, 50 % writes | 20.9 / 12.6, 137k | **18.6 / 12.2**, 150k |
| 12×32, 4 KiB, 90 % writes | 53.1 / 43.8, 48.3k | **46.2 / 42.2**, 51.5k |
| 8×16, 128 B, 50 % writes, 1M keys, `--capacity 32M` | 11.24 / 4.23, 305k | 11.19 / 4.13, 309k |

Reviewed and left alone: the per-hit refcount on ≥ 1 KiB values (`Entry::clone` in the
GET path puts a `lock xadd` on the header line every reader of that key must load; only
matters for skewed key popularity, which the uniform bench does not exercise — revisit
with the slab allocator, when the entry layout changes anyway); 8 `Acquire` loads per
bucket in `Table::find` (free on x86, costs `ldar`s on aarch64 — unmeasurable here);
`path.contains` in `find_path` (O(n²) over ≤ 256 hops, only at 7/8 load); grouping
`set_many` by shard (16 entries over 16 shards already take ~one lock each).

## Round 10: io_uring and kTLS study (2026-08-30)

Question: would io_uring (fewer syscalls, zero-copy send) or kTLS (kernel-side record
crypto) buy anything? Everything below was re-measured today on the same box (Linux 6.18,
`tls` module available, io_uring enabled): server user/sys CPU per request from `/proc`,
min of 3 alternating 6 s runs after a 2 s warm-up, syscalls per request counted with an
`LD_PRELOAD` shim around `recv`/`writev`/`epoll_wait`, user-side profile from `perf record
-e cycles:u` (no root, so no kernel symbols).

### Baseline: plain vs TLS (rustls 0.23 / ring, tokio-rustls 0.26)

| profile | plain (user / sys) | TLS (user / sys) | TLS cost | syscalls per request, plain → TLS |
|---|---|---|---|---|
| A: 8×16, 128 B, 10 % writes | 4.3 / 2.5 = 6.8 µs, 404k | 5.8 / 4.9 = 10.7 µs, 309k | +57 % | recv 0.18 → 0.21, writev 0.17 → **0.58**, epoll 0.09 |
| B: 8×16, 1 KiB, 50 % writes | 25 / 17.5 = 43 µs, 99k | 36 / 12.8 = 49 µs, 87k | +14 % | recv 0.18 → **0.68**, writev 0.35 → 0.85 |
| C: 12×32, 4 KiB, 90 % writes | 66 / 55 = 120 µs, 27k | 93 / 57 = 150 µs, 24k | +25 % | recv 0.41 → **2.1**, writev 0.37 → 0.96 |
| D: 64×2, 128 B, 10 % writes | 5.1 / 5.9 = 11.0 µs, 256k | 6.9 / 8.1 = 15.0 µs, 216k | +37 % | recv 0.61, writev 0.61 → **1.0** |

Plain TCP makes about half a syscall per request: pipelining amortises `recv` and `writev`
over ~5 requests, and `epoll_wait` over ~11. The kernel time that remains
(2.5 µs on A for ~2.5 KiB out + 0.5 KiB in) is loopback TCP itself.

Where TLS spends its extra time, from `perf` (user side): ring's AES-GCM is ~10 % of user
time on A (≈ 0.6 µs) and ~9.5 % on C (≈ 9 µs, decrypting 32 KiB of `set` bodies per
request); the rest of the user delta is rustls record framing, tokio-rustls glue and the
extra copy rustls makes between its deframer buffer and ours. The **larger** part of the
small-request overhead was kernel time, and the syscall counts say why: `writev` per
request tripled. No `EAGAIN` or partial writes were involved (counted: zero) — the server
was simply flushing three times per `recv`.

### Cause and fix: one record per `poll_read`

tokio-rustls's `poll_read` goes through rustls's `Reader::fill_buf`, which hands out one
decrypted record per call, and a client writes each request as its own record. So under
TLS the connection loop in `tcp.rs` saw one or two requests per wake, flushed, and polled
again — even though rustls had already decrypted the whole `recv`. `Drained` in
`crates/server/src/tcp.rs` wraps the handshaken stream and, after the inner read has done
its I/O, copies the rest of the decrypted plaintext out through `ServerConnection::reader()`
synchronously (no syscall). Plain TCP is untouched.

| profile | TLS before | TLS with `Drained` | plain, for reference |
|---|---|---|---|
| A | 10.7 µs, 309k | **8.6 µs** (5.8 / 2.9), 345k (−20 % CPU) | 6.8 µs, 404k |
| B | 49 µs | 49 µs (neutral: a 16 KiB body is one record per request anyway) | 43 µs |
| C | 150 µs | 150 µs (neutral) | 120 µs |
| D | 15.0 µs, 216k | **13.0 µs** (6.8 / 6.2), 231k (−13 %) | 11.0 µs, 256k |

`writev` per request on A: 0.58 → 0.22 (plain: 0.17); sys time is back to the plain
level. What TLS still costs after this is user-side: +1.8 µs on A, +6 on B, +30 on C.

### kTLS

kTLS (`setsockopt(SOL_TLS)` after a rustls handshake; the `ktls` crate, 6.0.2 from April
2025, does exactly this on top of tokio-rustls and needs the kernel `tls` module, TLS 1.3
AES-GCM/ChaCha20 which we already restrict to) would move AES-GCM into the kernel and
remove rustls's per-record buffer copy: reads would land in our buffer once, as with plain
TCP. It does not remove the crypto — the kernel's `gcm(aes)` (VAES/AVX2 on this CPU since
6.11) costs about what ring costs per byte, and software kTLS RX is widely reported as
break-even or worse than user-space rustls, because each record goes through the async
crypto API with an `aead_request` allocation. The wins kTLS is known for — `sendfile` /
`splice` of file data through an encrypted socket — do not apply: nothing here comes
from a file.

Upper bound of what it could take back: the copy and framing share of the remaining TLS
delta, perhaps 1 µs of A's 8.6 and 10–15 µs of C's 150
(5–10 % of TLS-mode CPU, nothing in plain mode), against: a second I/O path in `tcp.rs`
and `http.rs` (control messages for alerts and `KeyUpdate` arrive as `EMSGSIZE`/`cmsg`
and must be handled by hand; `close_notify` on shutdown), a kernel-module dependency
(`modprobe tls`), TLS 1.3 `KeyUpdate` and 0-RTT caveats, and a client whose TLS path is
`node:tls`/rustls and gains nothing. Not worth it at these request sizes; revisit only if
TLS mode ever carries multi-megabyte values, where the copy dominates.

### io_uring

Syscalls are already ~0.45 per request on the read-heavy profiles and ~0.9 on the 4 KiB
one; at a few hundred nanoseconds each that is 2–4 % of A and under 1 % of C. io_uring
removes the syscall entry/exit and the `epoll_wait`, not the TCP stack, which is where the
sys time is. `IORING_OP_SEND_ZC` needs sends of ~10 KiB and up to beat a copy; ours are
2–11 KiB. Multishot `recv` with provided-buffer rings would also displace the single
reusable read buffer that request bodies are borrowed from (round 7's zero-copy bodies),
so it is a redesign of `FrameReader`, not a drop-in. The runtime options are
`tokio-uring` (maintenance mode), `monoio`/`glommio` (thread-per-core, would replace
tokio wholesale — tokio itself is ~2 % of the profile, `--per-core` already exists for
the scheduling side), or `luring` from loona (an io_uring layer *on top of* tokio, last
commit April 2025, README calls the project experimental, no published numbers). The
tarweb write-up demonstrates zero syscalls per request with io_uring + kTLS but reports
no benchmarks, and needed a kernel patch for `setsockopt` through io_uring at the time
(`SOCKET_URING_OP_SETSOCKOPT` landed in 6.7).

Decision: neither. The measurable TLS overhead that was syscall-shaped is gone with
`Drained`; what is left is crypto and copies at sizes where the kernel does them no
cheaper. If a future profile shows syscalls above ~2 per request (many connections, no
pipelining), the cheap first step is `--per-core` plus `SO_BUSY_POLL`, not io_uring.

## memcached comparison (2026-08-30)

memcached 1.6.45 (`docker.io/library/memcached`, rootless podman on the host network,
`-t 12 -m 1024`) driven by memtier_benchmark 2.5.1, same box, same method: server
user+sys from `/proc` over a 6 s run after a 2 s warm-up, divided by requests. memtier
pipelines 16 requests per connection like our bench; with `--multi-key-get` it turns the
Set:Get ratio into the width of one mget, and memcached has no multi-key set, so the
batched shapes are only comparable per key-op. memtier is a C client and drives ~2× the
requests per second our tokio bench does; the loopback bench is client-bound on both sides,
so only server CPU per request is compared.

| shape | memcached | oxicache (client before / after round 11) |
|---|---|---|
| single key, 8×16, 128 B, 10 % writes | 1.5 µs/req (1.88M req/s; 1.4 µs when rate-limited to 900k) | 2.5 → **1.4 µs/req** (0.9M → 1.4M req/s) |
| single key, 8×16, 1 KiB, 50 % writes | 3.5 µs/req (1.25M req/s) | 3.1–3.8 µs/req (0.6–0.7M) |
| single key, 64×2, 128 B, 10 % writes | 5.3 µs/req (0.65M; 96 % misses — cheaper) | 6.3 µs/req (0.38M, 62 % hits) |
| 16-key batches, 8×16, 128 B, 10 % writes | 1.07 µs per key-op (mget 16 + single-key sets, 9.1 µs/req) | **0.43 → 0.37 µs per key-op** (6.9 → 5.9 µs/req) |
| 16-key batches, 64×2, 128 B | 1.4 µs per key-op (9-key mget) | **0.69 → 0.64 µs per key-op** (11 → 10.3 µs/req) |

So: per key in a batch, oxicache is ~2.5–3× cheaper; per single-key request the two are
now at parity (1.4 vs 1.5 µs). The single-key gap before round 11 was not in user time
(oxicache 0.72 µs/req vs memcached 0.63) and not in syscall count (0.47 per request:
recv 0.17, writev 0.17, epoll 0.07, futex 0.06); it was kernel time, 1.67 vs 0.83 µs/req,
because the server saw ~5.7 requests per `recv` from our client where memtier writes its
16-deep pipeline in one packet. Round 11 fixed that on the client side.

## Round 11: client write packing, busy polling (2026-08-30)

The Rust client's writer already coalesced whatever was queued when it woke, but it woke
on the first queued request: the other callers released by the same reply batch were
still being scheduled, so a flush carried ~1.4 requests and the server got ~5.7 per
`recv`. Now the writer yields one scheduler turn before flushing when the pending flush
is under 16 KiB (`YIELD_BELOW`), then drains again. Server-side packing on single-key
requests went from 0.174 to 0.072 `recv` per request (14 requests per read).

Server CPU per request and req/s, same server binary, 2 alternating runs:

| profile | old client | new client |
|---|---|---|
| 8×16, single key, 128 B, 10 % writes | 2.42 µs, 934k | **1.43 µs, 1.39M** (−41 %) |
| 8×16, 16 keys, 128 B, 10 % writes | 6.8 µs, 424k | **5.95 µs, 480k** (−12 %) |
| 8×16, 16 keys, 1 KiB, 50 % writes | 43.3–45.6 µs, 83–96k | 45.0 µs, 89k (neutral; a request is one 16 KiB flush, above the yield threshold) |
| 64×2, 16 keys, 128 B | 11.5 µs, 255k | **10.3 µs, 310k** (−10 %) |

Without the size cap the 1 KiB profile lost 5–10 % (the yield delayed 16 KiB requests
that already fill their packets); with it, neutral.

The TypeScript client needed nothing: its microtask flush runs after every continuation
released by a `data` event, so the server already sees ~16 requests per `recv` (0.06
`recv`/request measured with the shim). Its lower req/s is its own CPU (msgpack, promise
machinery), not the wire.

Busy polling, tried on the server with the new client: `SO_BUSY_POLL=50` on accepted
sockets, `EPIOCSPARAMS` (50 µs, budget 64) on tokio's epoll fds, both, and
`prefer_busy_poll` — all within ±3 % of the baseline on single-key, 16-key and 64×2
shapes (both settable unprivileged on this kernel). Loopback traffic has no NAPI context
to poll; evaluating it needs a real NIC, and then a server knob that does not exist.
Rejected, no code kept.

## Round 12: protocol change — single-key ops and BATCH (2026-08-30)

The wire protocol lost its multi-key bodies: GET/SET/DEL carry one key, and BATCH carries any
mix of them as nested frames, answered one nested frame each. The server serves runs of the
same op in a batch together (the old `get_many` prefetch pass, one epoch pin per SET/DEL
run), and streams the replies under a header patched at the end (`FrameWriter::begin`/`end`;
`Piece::Own` keeps spilled chunks mutable for that) — the first version collected replies in
a `Vec` and cloned every hit's entry to know the length up front, which cost +8 % on 16-key
gets and +17 % at 64×2.

Same client build technique as round 11 (the client changed with the protocol, so this is a
client+server comparison), server CPU/req and req/s, 2 runs:

| profile | before (round 11) | after |
|---|---|---|
| 8×16, single key, 128 B | 1.43 µs, 1.39M | 1.35–1.42 µs, 1.44–1.53M |
| 8×16, 16-key batch, 128 B | 5.95 µs, 480k | 6.1–6.2 µs, 435k |
| 8×16, 16-key batch, 1 KiB, 50 % writes | 45 µs, 89k | **38–39 µs, 105k** |
| 64×2, 16-key batch, 128 B | 10.3 µs, 310k | 10.8 µs, 306k |

Batch items carry a 5-byte header each way instead of the 4–5 bytes the packed lists used, so
the small-value batches pay ~1–2 % more bytes and the client encodes/indexes one frame per
item; the 1 KiB profile gains from SET replies no longer being one status for the whole
batch (nothing to roll back) and from the writer's `len` counter replacing a size pass. The
client's `Outcome` indexes replies by offset into the one response buffer — no `Bytes` slice
(refcount) per item, only for the slots that are read.

## Container (2026-08-30)

The `Dockerfile` (rust:1-bookworm builder → debian:bookworm-slim runtime, same release
profile) benched with the same harness, server CPU/req from `/proc` of the containerised
process (visible from the host under rootless podman):

- **`--network host`: containerisation costs nothing.** Alternating runs of the native
  binary and the image binary on the 16-key 128 B profile land in the same 5.9–7.5 µs
  spread; single-key runs are identical (1.36 µs, ~1.5M req/s). The image's binary is
  byte-different (upstream rustc/LLVM 22.1.8 vs Void's 22.1.4) but measures the same. An
  early reading of +20 % for the container was leftover load, not the container.
- **Rootless port mapping (`-p 4433:4433`) is the expensive mode**: every byte crosses the
  `pasta` userspace proxy. 16-key profile: 312k req/s vs ~430k, pasta burns 1.4 µs/req of
  its own (0.45 cores at this load) and the server's own CPU/req rises to ~8.2 µs (worse
  batching through the relay). Use `--network host` for a cache, as the README says.

## Release profile check (2026-08-30)

Is `lto = "fat"`, `codegen-units = 1`, `panic = "abort"` (opt-level 3 by default) optimal?
The two untried knobs, measured min-of-3 alternating on the 16-key 128 B and 1 KiB 50/50
profiles, same harness:

| variant | 16-key 128 B (total µs/req) | 1 KiB 50/50 |
|---|---|---|
| current (fat, opt 3) | 6.40–6.51 | 38.6–40.7 |
| opt-level = 2 | 6.21–6.67 | 38.2–41.0 |
| lto = "thin" | 6.20–6.66 | 38.4–39.6 |

All three overlap within noise, so the profile stays (`target-cpu=native` and the allocator
were settled earlier). The one untried lever left is PGO/BOLT, which would need a
representative training workload and a two-phase build.

## Round 13: client-side copies and codec scaffolding (2026-08-30)

A findings pass over both clients and the wire codec (the server's own hot path was
covered in rounds 6–9). Same harness: 2 s warm-up, 6 s runs, min of 3 alternating runs,
server user+sys from `/proc`, client task-clock from `perf stat`.

Rust client (same baseline server binary, alternating client binaries):

| change | measurement | verdict |
|---|---|---|
| batch bodies presized (`BatchEncoder` starts at 512 B instead of 4 B; `Batch::with_capacity` when the size is known — the bench sizes read and write batches separately) and SET values serialised straight into the request/batch buffer (`BatchEncoder::set_with` / `put_set_key`) instead of an `rmp_serde::to_vec_named` `Vec` copied in; bench harness reuses its key/slot scratch across iterations | 16-key 128 B: client 8.8–9.4 → 5.9 µs/req, 400k → 470k req/s (+17 %, every pair); 16-key 1 KiB 50/50: client 26 → 21 µs/req, req/s +2 %; single-key unchanged (1.3 µs/req both) | kept |
| client writer `inline_limit` 64 KiB → 4 KiB: request bodies of 4 KiB and up ride as `writev` iovec entries instead of being copied into the coalescing chunk | 1 KiB 50/50: client 21.4 → 19.5 µs/req (−9 %, every pair), req/s +6 %; 4 KiB 90 % writes: req/s +2.2…+3.1 % (every pair) | kept |

Server (same new client, alternating server binaries):

| change | measurement | verdict |
|---|---|---|
| batch GET/DEL/SET runs collected into per-batch scratch `Vec`s with exact length, replacing the `once + from_fn` run iterators whose size hint of 1 made `get_many`'s scratch regrow 1→2→…→16 per run | 16-key 128 B: 6.2 → 5.6 µs/req (−9 %, every pair — recovers the round-12 slip), +2…5 % req/s; 1 KiB and 4 KiB neutral-to-positive | kept |
| `FrameReader::fill` reserves the rest of a pending frame in one step once at least half of it has arrived; bounded by the bytes already received, so round 9's no-trust-the-header property holds | 4 KiB 90 % writes (66 KiB frames): req/s +2.5 % every pair, server CPU/req −3 % avg; the mechanism matters most for frames well past 64 KiB | kept |
| HTTP responses through `FrameWriter::take_bytes` (no copy for a single-piece response, one exact-size copy otherwise) instead of `take`'s per-piece `to_vec` + unsized collect | not measured — there is no HTTP bench; strictly fewer copies and allocations per response | kept |

TypeScript client (same baseline server, alternating checkouts, bun 1.3.14):

| change | measurement | verdict |
|---|---|---|
| shared msgpack `Encoder`/`Decoder` instances (the per-call `encode()` helper constructs an Encoder with a fresh 2 KiB buffer every time); frame encoders store header bytes directly — no per-frame `Writer` + `DataView` — with string keys UTF-8-encoded into a reused scratch; batch replies decoded into results in one pass (no intermediate `Reply` objects); `FrameReader` parses frames in place from a socket chunk when nothing is accumulated (one copy per response byte instead of two); keepalive as one persistent timer instead of a `clearTimeout`/`setTimeout` pair per flush | 16-key 128 B batches: 21.5k → 27.3k req/s (+28 %), client CPU 64 → 46 µs/req; single-key 128 B: 204k → 294k req/s (+43 %), client CPU 5.9 → 3.8 µs/req; every pair | kept |

The 1 KiB and 4 KiB profiles show the round-4 equilibrium effect throughout: a cheaper
client shifts loopback packing, so server CPU/req moves ±4 % between client builds even
under identical server binaries; req/s and client CPU are the comparable numbers above.

Protocol-v1 leftovers dropped along the way: `decodeValues`/`decodeFlags` and the v1
protocol comment in `wire.ts`, stale `_multi` doc comments in the Rust client.

## Metrics counters (2026-08-31)

`GET /metrics` (Prometheus text) added per-shard relaxed counters to the engine —
get/del hits and misses, evictions — on a 128-aligned stats line per shard, plus
front-end counters (auth failures, refused SETs) off the hot path. The first cut
incremented a shard counter per key and cost +3–5 % server CPU/req on all three
profiles (12 threads write the same per-shard lines); `get_many`/`del_many` now tally
locally and add once per batch, which measures neutral. Three alternating pairs,
quiet machine, min-of-3 (baseline → with metrics):

| profile | baseline | with metrics |
|---|---|---|
| 8×16, 16-key batch, 128 B | 5.34–5.57 µs/req | 5.40–5.45 µs/req |
| 8×16, single key, 128 B | 1.24–1.26 µs/req | 1.24 µs/req |
| 8×16, 16-key batch, 1 KiB 50/50 | 36.91–37.74 µs/req | 36.07–36.99 µs/req |

Deltas flip sign between pairs on every profile; the per-key variant's regression was
outside that band and is the shape to avoid in future counters.

## Round 14: glibc fast paths and per-wake epoch pin (2026-08-31)

`perf` on the 16-key 128 B profile put ~15 % of user time in glibc's allocator —
`unlink_chunk` alone at 7.5 % — and 4 % in `Guard::flush`/`try_advance` on the
single-key profile. Same harness as round 13 (2 s warm-up, 6 s runs, min of 3
alternating pairs, server user/sys from `/proc`); profiles: A single key 128 B 10 % w,
B 16-key batch 128 B 10 % w, K 16-key 1 KiB 50/50, W 12×32 16-key 4 KiB 90 % w
(66 KiB frames), E 16-key 128 B 50 % w, 1M keys, `--capacity 32M` (evicting).

| change | measurement | verdict |
|---|---|---|
| small entries allocated 16-aligned with the header placed at the first 64-byte boundary inside a `PAD = 48`-byte-padded allocation (`Meta::pad` records the offset for `Drop`), replacing the round-8 `align = 64` allocation: glibc serves `align > 16` through `_int_memalign`, which bypasses the per-thread tcache, so every small entry paid the arena path | B: user 4.23 → 3.99 µs/req (−5.5 %, every pair), +3 % req/s; E: user −5.5 % (both pairs); A, K, W neutral; RSS flat. `_int_memalign` gone from the profile, `unlink_chunk` 7.5 → 4.1 % | kept |
| one epoch pin per connection wake (`serve_connection` drains every buffered frame under a single guard; `dispatch` takes `&Guard`): the cache's per-request pins become re-entrant counter bumps instead of full fences, and a single-key GET borrows its entry under the wake's pin (`Cache::get_in`) with no refcount round-trip | A: total 1.385 → 1.362 µs/req, better in 6/6 pairs (−1.5 %); B, W neutral | kept |
| `GLIBC_TUNABLES=glibc.malloc.tcache_count=1024` (default 7 chunks per bin; a 16-SET batch frees in bursts that overflow it). Env-only — no `mallopt` — so it ships as a `Dockerfile` `ENV` and a README note rather than in `tune_allocator` | E: user 12.3 → 10.3 (−16 %), total −20 %, +14 % req/s (both pairs); A: +6–7 % req/s, total neutral; B, W neutral | kept (deployment env) |

Still open, in expected-value order: a size-class slab on an `MADV_HUGEPAGE` region
(glibc is still ~14 % of B-profile user time, and 1 KiB+ entries never fit tcache);
PGO — blocked on this box, rustc 1.98 has no matching `llvm-profdata` (no rustup
`llvm-tools`, no Void llvm package installed) and BOLT is likewise absent; the idle
deadline costs ~2–3 % of the single-key profile (`Instant::now` twice plus a timer
(de)registration per wake) but a coarser scheme needs care around the flush-stall
semantics; deferring the small-retire `Guard::flush` from per-SET to per-wake
(round 9 showed cross-request deferral hurts allocator warmth; within a wake it
would not, but it needs a `set_many` variant that hands `Retired` back).

## Round 15: size-class slab on huge pages (2026-08-31)

The round-8 plan, finally executed: entry allocations leave glibc for a process-wide
size-class slab (`crates/core/src/slab.rs`). Per-class free lists under short
mutexes, fronted by per-thread magazines that refill/flush ~64 KiB of chunks at a time
(drained to the lists when a thread exits); chunks are carved from 8 MiB regions,
2 MiB-aligned and `MADV_HUGEPAGE`d. Classes: 64-byte steps to 1 KiB, then four per
doubling to 64 KiB (waste ≤ 1/4 + 63 B); every class is a multiple of 64, so entries are
cache-line aligned for free and round 14's padded-allocation trick is gone. Entries
beyond 64 KiB stay on glibc (exact size, `Meta::class = 255`). Allocation on one thread,
free on whichever thread flushes the epoch collector; the magazines fall back to the
central lists during TLS teardown.

Same harness, both binaries under the shipped `tcache_count=1024`, min of 3 (2 for A/W)
alternating pairs — better in **every pair on every profile**:

| profile | before (user / total µs/req, req/s) | slab | user delta |
|---|---|---|---|
| A: single key 128 B | 0.58 / 1.31, 1.55M | 0.51 / 1.21, 1.63M | **−12 %** |
| B: 16-key 128 B | 3.97 / 5.25, 528k | 3.45 / 4.60, 626k | **−13 %** (+18 % req/s) |
| K: 16-key 1 KiB 50/50 | 21.7 / 36.0, 125k | 14.3 / 28.5, 163k | **−34 %** (+30 % req/s) |
| E: eviction 128 B 50 % w | 10.2 / 12.2, 378k | 8.75 / 10.6, 422k | **−14 %** |
| W: 12×32 16-key 4 KiB 90 % w | 124 / 247, 17.7k | 104 / 227, 18.9k | **−16 %** |

Huge pages materialise (THP `madvise` mode): 270 of 300 MB RSS on `AnonHugePages`
during a B run. RSS on the 4 KiB write profile is flat at 771 MB over 16 s. `perf` on K
afterwards: glibc `malloc` is 1.6 % of user time (the `_int_malloc`/`unlink_chunk`/free
family was ~20 % on this shape); what remains is `Table::find` 20 %, `Shard::set` 20 %,
`dispatch` 15 %, entry drop glue 11 %, the non-temporal value copy 10 %, and dead-entry
compaction ~10 % — compaction is the next visible target.

The trade, measured: slab memory is never returned to the kernel, per class. A server
that serves one value-size mix and then switches (a 1 GB budget of 4 KiB entries, then
128 B entries) plateaus at the *sum* of the two mixes' peaks — 1.22 GB RSS in that
experiment — because the old classes' chunks cannot serve the new sizes. It stops there;
steady mixes and same-size churn reuse chunks exactly. If mix shifts ever matter, the
follow-up is one-way splitting of larger free chunks into smaller classes.

## Round 16: compaction fused, write-path prefetch (2026-08-31)

The two items round 15's profile pointed at, measured separately, same harness, both
sides under `tcache_count=1024`:

| change | measurement (vs the round-15 binary) | verdict |
|---|---|---|
| dead-entry compaction walks once: the cost of kept entries is summed off the line the liveness check just loaded (`compact` returns it), replacing the second full dereferencing walk that recomputed `small_bytes`; the lookahead prefetches only the header line (`Entry::prefetch_header`) — a queue walk never reads value bytes, so `Entry::prefetch`'s value lines were wasted bandwidth | K: user better 3/3 pairs (−1.5 %), req/s +3 % every pair (161.5k → 166k); `compact`+`maybe_compact` fell from ~10 % of K user time to 1.7 % | kept |
| `set_many`/`del_many` prefetch candidate buckets, then tag-matching entries, before the write pass (the `get_many` pattern from round 6): the insert's existence check dereferences entries for a key compare, previously a cold miss inside the shard's critical section; the `I::IntoIter: Clone` bound on `set_many` is gone (fit-checking happens in the locate pass) | K: user −2.4 %, 3/3 pairs; E: user 8.68 → 8.29 (−4.5 %, 3/3), +4 % req/s; B: +1–2 % req/s every pair; A and W neutral | kept |

Cumulative on K vs round 15: user ~14.5 → ~14.0, req/s 161k → 167k. Less than the
~10 % + 20 % the profile shares suggested: the compaction walk's second pass was
partly cache-hot, and the set-side prefetch converts stalls in `find` (20 → 12.7 %)
into visible overlap work in `prefetch_entries` (12.7 %) rather than removing the
DRAM traffic. The K profile is now: `Shard::set` 25 % (with `maybe_compact` inlined),
`find` + `prefetch_entries` 25 %, non-temporal copy 12 %, entry drop glue 10 %,
`dispatch` 9 %, glibc ~4 % — dependent memory latency and the value copy itself,
with no cheap structural waste left visible.

## memcached comparison, container vs container (2026-09-01)

The 2026-08-30 comparison re-measured with both servers in the same shape: each runs in a
rootless podman container on `--network host` — oxicache from the `Dockerfile` image built
at HEAD (the image's `GLIBC_TUNABLES=glibc.malloc.tcache_count=1024`, `OXICACHE_CAPACITY=1G`),
memcached 1.6.45 from `docker.io/library/memcached` with `-t 12 -m 1024`. Same box, every
other container stopped, load average below 0.4 at the start of each sweep. Method as in
round 13: server user+sys from `/proc` of the containerised process over a 6 s run after a
2 s warm-up, divided by requests; min of 3 alternating reps, spread ±2 % on every row.

One method change from 2026-08-30: **both key spaces are prefilled** (100k keys at the row's
value size) before the warm-up, so every GET hits on both sides. The old memcached numbers
were partly measuring misses, which are cheaper — that is why its single-key 128 B figure
rose from 1.5 to 1.58 µs/req (text) between the two runs.

Drivers: `oxicache-cli bench` and memtier_benchmark 2.5.1, the latter on memcached's cheaper
binary protocol wherever it supports it.

| shape | memcached | oxicache | ratio | asymmetry |
|---|---|---|---|---|
| single key, 8×16, 128 B, 10 % writes | 1.50 µs/req, 2.15M req/s | **1.20 µs/req**, 1.58M | −20 % | |
| single key, 8×16, 1 KiB, 50 % writes | 3.54 µs/req, 1.38M | **1.53 µs/req**, 1.23M | −57 % | |
| single key, 64×2, 128 B, 10 % writes | 5.42 µs/req, 684k | **4.64 µs/req**, 470k | −15 % | oxicache's throughput on this shape moved 470–507k between reps while its CPU/req held at 4.64–4.73; read the CPU number, not the req/s |
| 16-key batch, 8×16, 128 B, 10 % writes | 1.47 µs/key-op (8.82 µs/req), 3.17M key-ops/s | **0.266 µs/key-op** (4.26 µs/req), 11.1M | 5.5× | memcached has no multi-key SET, so this is mget-16 + single-key sets against our 16-key batches: only the per-key-op column compares, and what it compares is the protocol, not two engines doing the same work. Text protocol forced — memtier rejects `--multi-key-get` with `memcache_binary`, worth 2–7 % to memcached. Write mix 11.1 % of key-ops against our 10 % |
| 16-key batch, 64×2, 128 B, 10 % writes | 1.61 µs/key-op (9.68 µs/req), 2.44M | **0.506 µs/key-op** (8.10 µs/req), 6.11M | 3.2× | as above |
| 16-key batch, 8×16, 1 KiB, 50 % writes | 2.13 µs/key-op (4.01 µs/req), 1.60M | **1.61 µs/key-op** (25.8 µs/req), 3.08M | 1.3× | as above, except the write mix is 50 % of key-ops on both sides |

### What is still not equal, on every row

- **The clients are different programs.** Nothing speaks both protocols, so memtier (C, 8
  threads) drives memcached and our tokio bench drives oxicache. Per request they cost about
  the same — ours 3.44 cores at 1.52M req/s (2.26 µs/req), memtier 4.0–4.5 cores at
  1.7–2.1M (2.2–2.7 µs/req) — but memcached's runs keep more of the 12 cores busy (≈7.4
  against ≈5.3), so part of its per-request CPU is SMT and cache contention rather than
  server work. Bounded below by the rate-limit check.
- **Huge pages, one-sided.** The slab `madvise(MADV_HUGEPAGE)`s its regions; memcached's
  `-L` refuses on this box ("Transparent huge pages support not detected") because THP is in
  `madvise` mode, not `always`. We get huge pages and memcached cannot opt in.
- **Not the same product.** memcached items carry TTL, flags, CAS, LRU maintenance and slab
  rebalancing; oxicache entries have none of that and the server has no TTL at all. Some of
  memcached's per-op cost buys features this one does not offer.
- Values here are MessagePack (a 128 B string is ~131 B on the wire) against memtier's raw
  bytes, and every req/s column is client-bound on both sides — context, not a result.

All four point the same way, mildly in oxicache's favour.

### Checks run alongside

| check | result |
|---|---|
| oxicache native vs in its container, shapes A and B, 3 alternating reps | 1.183–1.222 vs 1.200–1.214 µs/req, and 4.241–4.302 vs 4.260–4.310 — overlapping. Containerisation on `--network host` costs nothing, as the 2026-08-30 container section found |
| memtier rate-limited to oxicache's request rate (196k/conn × 8), single key 128 B | 1.73 vs 1.71 µs/req unlimited — the gap is not an artefact of memcached being driven harder |
| memcached text vs binary protocol | binary is cheaper: 1.54 vs 1.58, 3.55 vs 3.69, 5.42 vs 5.81 µs/req on the three single-key shapes. Unavailable for the batch rows |

## Round 17: memcached's segmented LRU, memory per record below memcached's (2026-11-30)

The engine now uses memcached 1.6's default eviction, its segmented LRU
(`crates/core/src/slru.rs`; policy and hit ratios in `bench/hitratio/README.md`).
oxicache has no TTL, flags or CAS, so the rest of the round cuts memory per record to at or
below memcached's at every size.

**Measured with** `bench/hitratio/mem.sh`: oxicache and memcached 1.6.24 (`-t 4`) each get a
256 MiB limit and are filled with unique keys until they evict; the table is process RSS per
resident item. Keys are ~13 B; values are strings, which oxicache stores
MessagePack-encoded (+2 B).

| value | before | after | memcached | after vs memcached |
|---|---|---|---|---|
| 16 B | 163 B | **84 B** | 102 B | −18 % |
| 100 B | — | **181 B** | 199 B | −9 % |
| 200 B | 360 B | **284 B** | 315 B | −10 % |
| 1000 B | 1338 B | **1179 B** | 1200 B | −2 % |
| 4000 B | — | **4193 B** | 4589 B | −9 % |

RSS now stays within the budget (247–264 MiB against the 256 MiB limit; memcached uses
262–277 MiB). Before this round oxicache ran up to 26 % over its budget.

| change | why |
|---|---|
| entry header 64 → 32 B; the key is stored inline after the header, at its own length, and `Key`'s fixed 30-byte slot (plus a second allocation for longer keys) is gone | the header held the key slot whatever the key length; refcount and lengths now fit in `u32`, since frames cap both at 64 MiB |
| slab classes in 32-byte steps up to 1 KiB (was 64), and 8 classes per doubling above it (was 4) | padding averaged half a step per entry; above 1 KiB, quarter-doubling classes wasted up to 25 % (230 B on a 1 KB value). memcached's growth factor is 1.25 |
| an entry is charged its real footprint: slab chunk plus 24 B for its index and queue slots (was key + value + a flat 128 B) | the budget now bounds RSS |
| index bucket arrays `mmap`ped directly, not `Box<[Bucket]>` | glibc `malloc_stats` showed one thread arena with 119.6 MB of system bytes and 75.5 MB in use. Each doubling of the index or a queue left its previous buffer behind as a hole the arena kept resident, about 14 B per record |
| queues are FIFOs of fixed 4096-slot blocks, not `VecDeque` | same arena holes (`realloc` of an arena chunk never moves it to `mmap`), plus up to 2× capacity slack. Same-size blocks recycle, with at most one partial block at each end |
| the non-temporal value copy streams whole 64-byte lines only | values now start right after the key, and a cache line split between plain and streaming stores cost a write-combining flush per entry: +30–45 % per op on 1–2 KiB values until fixed |
| prefetch the queue tails at the end of each write | the next write's rebalancing and eviction read them. Every record moves HOT → COLD before it is evicted, one entry read more per lifetime than the previous policy; overlapping that read brings evicting inserts back to the old cost |

Engine microbenchmark, single thread, 64 MiB, minimum of 7 runs (noise on this box is about
±10 %):

| op | previous engine (main) | segmented LRU, old layout | this round |
|---|---|---|---|
| set + evict, 128 B | 485–595 ns | 529–700 ns | 470–550 ns |
| get hit, 128 B | 63–93 ns | 90 ns | 78–79 ns |
| get miss, 128 B | 47–67 ns | 64–67 ns | 60–64 ns |
| set + evict, 1 KiB | 579–637 ns | 665–682 ns | 611–651 ns |
| get hit, 1 KiB | 48–115 ns | 69–74 ns | 47–61 ns |

## Hashing: one choice per use (2026-11-30)

| where | input | requirement | choice |
|---|---|---|---|
| server key → shard, bucket, tag | keys chosen by clients, often derived from end-user input | random per process, hard to collide on purpose, a few ns | `rapidhash::fast::RandomState`, with the index made collision-proof (below); since round 26 its output goes through one more multiply before it is split into fields |
| cluster ring, Rust and TypeScript clients | server names, keys | identical in both languages with no shared secret, so it cannot be keyed | MurmurHash3 x86_32, seed 0: the `murmur3` crate and the `murmur-hash` npm package (native ESM, no dependencies, side-effect free), replacing the hand-written copies. `testdata/ring.tsv` and the published vectors pin both |
| token check | the client's token | constant time | `subtle::ConstantTimeEq`, replacing a hand-written fold the compiler was free to short-circuit |

Keyed hashes considered for the server, ns per key (single thread, minimum of 9 runs):

| key | rapidhash fast | rapidhash quality | foldhash quality | ahash | SipHash-1-3 (std) |
|---|---|---|---|---|---|
| 12 B | 2.4 | 3.7 | 2.9 | 3.8 | 12.6 |
| 24 B | 4.7 | 5.5 | 5.5 | 7.2 | 16.1 |
| 48 B | 4.8 | 6.4 | 7.3 | 9.9 | 16.2 |
| 100 B | 6.0 | 6.7 | 6.0 | 9.4 | 27.0 |

SipHash would add 10–21 ns to a 60–80 ns hit. rapidhash documents itself as "minimally" DoS
resistant: it cannot be collided without its seed, but an interactive attacker might learn the
seed. Safety therefore comes from the index, not the hash:

- **Placement used to grow the table until it fit.** Seventeen keys with one full hash never
  fit, so the table doubled until the process ran out of memory. Keys sharing only their low
  bits forced the same doublings. Now a key whose two buckets are full while the table is under
  half its 7/8 load limit displaces an occupant of its home bucket instead (counted as an
  eviction). Growth happens only when the table is full, so its size is bounded by the live
  entries. Crafted collisions cost their two buckets, at most 16 slots per lookup, and can evict
  only entries in those buckets, which a token holder can already do with `DEL`.
- **The tag shared bits with the shard index** (bits 48..64 against the top log2(shards) bits),
  so within a shard part of the tag never varied. The tag is now bits 32..48, and asserts keep
  bucket indices and shard indices out of it.

Engine microbenchmark before and after: equal within noise.

## Round 18: networking stack review (2026-12-03)

A pass over `oxicache-wire::io`, the TCP and HTTP front ends and the Rust client's transport
for code that can go at no cost. Same method as before (server
user+sys from `/proc`, 2 s warm-up, 6 s runs, alternating binaries); this box has 4 CPUs,
server pinned to two and client to the other two, so the spread is wider than in earlier
rounds.

| change | measurement | verdict |
|---|---|---|
| server: serve a connection on the whole stream instead of split halves (`into_split` for plain TCP, `tokio::io::split` — a lock around every poll — under TLS); reads and writes already took turns on one task | plain single-key 1.45 vs 1.45 µs/req (5 pairs); TLS single-key, 16-key and 1 KiB 50/50 batches inside the run-to-run spread | kept: less code, no cost |
| HTTP: `FrameWriter::take_frame` hands the response body over with the frame header stripped, so a GET of a referenced entry (≥ 1 KiB) goes to hyper as the entry itself instead of a header+value copy that was then sliced; the per-request writer starts at 256 B instead of a 64 KiB buffer (`FrameWriter::with_capacity`) | 64 KiB GETs, 2 keep-alive connections: 52.4 → 48.9 µs/req (−7 %, every pair); 100 B GETs: 32.5 vs 32.7 µs/req (neutral) | kept; replaces `take_bytes` |

Looked at and left alone:

- `socket2` for the listener: tokio's `net` feature already depends on it, so dropping it
  removes no crate; `std`'s `TcpListener::bind` would also lose the 1024 backlog.
- The client's split stream and two I/O tasks: unlike the server, its reader and writer do
  run at the same time, and `FrameWriter::flush` is not cancel-safe, so one task with a
  `select!` would be a redesign, not a simplification.
- A `Drained` wrapper on the client's TLS reads: the server packs a flush into full
  16 KiB records, so a client read already carries many responses, and the next record is
  decrypted with no syscall.
- Replacing `subtle` with a hand-written constant-time compare: a few lines saved for a
  primitive that is easy to get subtly wrong.

## Round 19: TypeScript client (2026-12-03)

Harness: 8 connections × 16 in-flight calls, 100k keys, 128-character string values, 10 %
writes, against the release server; client CPU from `process.cpuUsage()`, server and client
pinned to separate cores on a 4-CPU box. Node 22.23 runs the built `dist/`, Bun 1.4.4 the
sources. Baseline: ~290k single-key calls/s and ~25k 16-key batches/s on both runtimes,
in line with round 13; the client is the bottleneck in every shape.

| change | measurement | verdict |
|---|---|---|
| `encodeBatchFrame`: string keys UTF-8-encoded straight into the frame with `encodeInto` (frame sized for the 3-bytes-per-unit worst case, trimmed with `subarray`) instead of one `TextEncoder.encode` allocation per key plus a copy | 16-key batches, Node: 26.9k → 37.8k/s (+40 %), client 40.8 → 27.3 µs/batch, every pair; Bun: 24.7k → 27.4k/s (+11 %), 45.9 → 41.3 µs/batch; single-key calls take another path, unchanged | kept |

Open: `@msgpack/msgpack` 3.1.3 decodes every string of up to 200 bytes in a JavaScript loop
(`utf8DecodeJs`, a hard-coded `TEXT_DECODER_THRESHOLD`); on these engines `TextDecoder` is
10–20× faster from ~16 bytes up (128 B: 708 vs 76 ns on Node, 3.8 µs vs 188 ns on Bun). The
loop was 19–28 % of client CPU in the profile. Routing strings over 16 bytes to
`TextDecoder` (patched in the bench harness only) took 16-key batches to ~79k/s on Node and
79–102k/s on Bun, and single-key calls up 25–50 %. The threshold is not an option and the
method and fields involved are private, so taking it means overriding library internals,
switching libraries, or getting it changed upstream. (Taken in round 54, which overrides them.)

`msgpackr` 2.1.4 was tried as the replacement (`useRecords: false`, `mapsAsObjects`,
`encodeUndefinedAsNil`, `int64AsType: "number"`; bigints left out) against the override
route — a decoder subclass that sends strings over 16 bytes to `TextDecoder` — two runs
each:

| shape | current | msgpackr | override |
|---|---|---|---|
| Node, single key | 299–300k/s | 384–396k/s | 370–387k/s |
| Node, 16-key batch | 42–44k/s | 87–97k/s | 83–84k/s |
| Bun, single key | 259–280k/s | 327–388k/s | 408–452k/s |
| Bun, 16-key batch | 29–30k/s | 73–76k/s | 81–91k/s |

The same gain either way: the string decode loop is the whole difference. `msgpackr` writes a
`bigint` as int64 before any extension is consulted, so the ext-0 decimal-string format in
docs/protocol.md cannot be produced through its API; it reads ext 0 as `undefined`, and its
extensions are one table per process, so registering ours would change decoding for every
other `msgpackr` user in the application; and it adds a native addon (`msgpackr-extract`) as
an optional dependency. Not adopted.

## Round 20: TTLs (2026-12-05)

`SETEX` and per-entry expiry, built so that a cache that never uses them pays nothing.
Measured on the engine alone, through `Cache`, with 16 B keys and 100 B values (loopback runs
on this 4-CPU VM spread ±30 %, too wide for differences this size). Instruction counts are
callgrind's over 250k SETs then 400k GETs. Wall time is min / median of 12 alternating runs
pinned to one core: single GETs and 16-key GET batches over 50k resident keys, and 16-key SET
batches drawing from 400k keys into 8 MiB, so every write evicts; "every entry with one" uses
a one-hour TTL.

| build | instructions, total | write path | read path |
|---|---|---|---|
| before | 662.1M | 460.5M | ~201M |
| TTLs, none used | 647.5M (−2.2 %) | 445.8M | ~201.7M |
| TTLs, every entry with one | 660.4M | 456.3M | — |

| build | GET, ns | 16-key GET batch, ns/key | 16-key SET batch, ns/key |
|---|---|---|---|
| before | 64.9 / 92.9 | 41.6 / 43.0 | 192.0 / 232.6 |
| TTLs, none used | 66.9 / 74.3 | 40.7 / 43.2 | 192.4 / 241.4 |
| TTLs, every entry with one | 68.1 / 81.0 | 41.7 / 43.3 | 197.0 / 256.0 |

All within this VM's run-to-run spread; the write path is slightly cheaper than before
because of the `live_front` split below.

How it stays free:

- **No memory.** The deadline is a 40-bit millisecond reading (34 years) split over the five
  bytes of padding the 32-byte entry header already had. Zero is no deadline, and the test
  is one compare: `deadline - 1 < now` wraps for zero.
- **No clock unless a deadline is involved.** `CLOCK_MONOTONIC_COARSE` through the vDSO,
  3.5 ns a read against 23 ns for `CLOCK_MONOTONIC`, at the kernel tick's resolution
  (1–4 ms). It is read at most once per request or batch, lazily: a hit on an entry without
  a deadline, a write without one into a shard that never held one, and a delete of an entry
  without one never read it.
- **No deadline tests in shards without TTLs.** A shard sets a flag on its first write with a
  deadline; until then its writes hand the queue walks a time of 0, which skips the test.
  The crawler skips such shards too.
- **Reclaim where the shard already is.** Every eviction and juggle step reads a queue's tail
  through `live_front`; it now also pops expired tails, so an expired entry always goes
  before a live one is evicted, at no extra cache miss. The fast path (the tail is live) is
  inlined with a single lookup of the queue front; the popping loop is out of line. Before
  that split, routing the tail checks through one non-inlined function cost writes +10 %
  of instructions, and looking the front up twice another ~4 %.
- **Readers never wait.** A reader that finds an expired entry answers not found and
  reclaims it only if the shard's mutex is free (`try_lock`).
- **A crawler for what nobody touches.** One background thread walks the shards that hold
  TTLs, 256 queue slots per lock hold, pausing 1 ms between chunks. Passes are spaced 1–60 s
  apart: the wait halves after a pass that found at least an eighth of the scanned entries
  expired and doubles after one that did not, so a cache full of short TTLs is swept often and
  one with long TTLs costs a pass a minute. It holds the cache weakly and stops with it.

Tried and dropped: a clock thread storing a millisecond counter in an atomic every 1 ms, so
that reading the time is one load. Its wake-ups cost 7–9 % wall time on single GETs on this
box (it shares cores with the workers) — far more than the 3.5 ns vDSO read it saved.

Trade-offs kept: a deadline is honoured to within one kernel tick; an expired entry reclaimed
in the middle of a queue (by a reader or the crawler) leaves its queue slot behind, as a
delete does, until it reaches the head or the queues are compacted; and there is no op to
change a TTL without rewriting the value.

Review follow-up. The crawler kept its place as an offset from a queue's head, which compaction
and head pops shift: in a mass expiry its own reclaims compacted the queues under it and one
pass reached only ~60 % of the expired entries. Its place is now a sequence number (each queue
counts its pops; compaction renumbers it), and a pass reaches all of them. A reader that
reclaims an entry no longer compacts the queues, so a GET never pays for that walk. `set` loads
the shard's TTL flag once instead of twice. Same harness, against the commit before:
643.9M → 636.1M instructions without TTLs (−1.2 %), 661.4M → 656.7M with them (−0.7 %).

## Round 21: engine simplification (2026-12-05)

A review of the whole engine for code that can go at no cost. Same harness as round 20,
against the commit before; wall time as medians of 8 alternating pinned runs.

| change | measurement | verdict |
|---|---|---|
| `evict_cold`: after `pull_cold` stops, COLD's front is already known to be empty or a live, unexpired, inactive entry, so it pops directly instead of asking `live_front` again | with the rest: 638.8M → 631.4M instructions without TTLs (−1.2 %), 655.1M → 649.4M with them (−0.9 %) | kept |
| the per-SET fit check reads the per-shard budget from `Cache` instead of `shards[0]`, whose line shard 0's writers keep modified | (included above) | kept |
| `get_many` no longer calls `Entry::prefetch` on each hit: round 8's `prefetch_entries` already requests the header and first value lines from the slot words, so the second request was a leftover stage | 16-key GET batches, 100 B: 40.9 → 40.6 ns/key; the build with only the prefetch restored measured 40.8 | kept; `Entry::prefetch` removed |

Code only, no measurable effect: one helper unlinks an index slot for `remove` and
`remove_if_same`; one PCG step for both placement walks; `Buckets` loses its `DerefMut` (and
the `unsafe` in it); `del_many` derives its stats tally like `get_many`; the stats counters
share one add; tests build caches through `Cache::for_tests`.

## Round 22: HTTP front end without hyper (2026-12-05)

Looked for HTTP/1.1 servers faster than hyper 1 that fit this server (tokio multi-thread
runtime, `Send` connection tasks, rustls, the shared connection limit and graceful drain):

| candidate | verdict |
|---|---|
| hyper with `pipeline_flush(true)` | one knob: queued responses go out in one write; measured below |
| xitca-http 0.9 | a fast h1 dispatcher on tokio, but its request body is a non-`Send` boxed body, so a connection cannot run on the multi-thread runtime; it needs xitca-server's thread-per-core `LocalSet` model and its own I/O and TLS traits. Not tried: the hand-rolled server below already matches the framed TCP front end, so there was nothing left for it to win |
| actix-http 3 | same shape: `Rc` services on single-threaded actix-rt workers. Not tried, same reason |
| may_minihttp, ntex | their own coroutine or runtime abstraction instead of tokio. Rejected |
| a minimal HTTP/1.1 server on `httparse` (hyper's own parser) | `h1.rs`, ~510 lines before its tests: every complete request in the read buffer is answered before one flush; large values go out by reference with `writev`; the body is handed to `dispatch` as a slice of the read buffer, no collect |

Harness: a keep-alive HTTP load generator (preloaded keys, 100 B values over 10k keys or
64 KiB values over 1k keys, `d` requests pipelined per connection), server pinned to two
CPUs and client to the other two on this 4-CPU VM, server user+sys from `/proc`, 2 s warm-up,
6 s runs, three alternating rounds. µs of server CPU per request, mean of the three:

| profile | hyper | hyper + `pipeline_flush` | `h1.rs` |
|---|---|---|---|
| 8 conns × 1, GET 100 B | 14.52 | 14.61 | 11.83 (−19 %) |
| 8 conns × 1, 10 % SET, 100 B | 14.83 | 14.81 | 11.98 (−19 %) |
| 8 conns × 16 pipelined, GET 100 B | 5.74 | 2.83 | 1.20 (−79 %) |
| 2 conns × 1, GET 64 KiB | 46.4 | 48.5 | 26.5 (−43 %) |

Throughput moved with it: 122k → 133k req/s single in flight, 341k → 1.58M req/s pipelined,
23.7k → 34.4k req/s for 64 KiB values. For scale, the framed TCP front end costs ~12.5 µs per
request at 8 × 1 and ~1.05 µs at 8 × 16 here: HTTP now costs about what TCP does, and
what is left is the syscalls and wakeups every server pays.

Kept: `h1.rs` replaces hyper, hyper-util and http-body-util. Behaviour is unchanged for
every existing test (the server's HTTP tests and the TypeScript client's HTTP transport
tests). Parsing is stricter than before in two places: a transfer coding other than plain
`chunked` is refused with 501, and a `Content-Length` that is not plain digits with 400.

Review follow-up (same day). A correctness review of `h1.rs` found, and this round fixed:
- Routing looked for `://` before removing the query, so `POST /get?x=http://h/del` ran a DEL.
  The query is now removed first, and only `http(s)://` targets have an authority removed.
- Output was unbounded. A pipelined burst of `/batch` requests from a client that never reads
  took the server from 8 MB to 1088 MB RSS, held until the peer closed. Now at most 1 MiB of
  responses is queued before a flush, and flushes are under the idle timeout: the same burst
  peaks at 66 MB and is freed at the timeout.
- Closing without reading the rest of a refused body reset the connection. Node's `fetch`
  saw EPIPE instead of a 413 (70 MB SET) or 401 (4 MB POST), and 9 of 20 1 MB POSTs with a
  wrong token failed. Closes now linger: write side shut, input read and dropped for up to 5 s.
  All of those now get their status.
- An unauthenticated HTTP connection held its slot for the idle timeout (300 s); now it gets
  the 30 s TCP `AUTH` cap, over the TLS handshake and first request together.
- The read buffer kept the size of the largest body for the connection's life; it is now
  replaced after any body over 1 MiB.
- Chunk lines and trailers accepted bare LF and other control characters (a desync vector
  behind a lenient proxy); they are now refused.
- Smaller spec fixes: HTTP/1.0 with chunked framing closes; `close` wins in `Connection`;
  1.0 keep-alive is acknowledged; HEAD answers carry no body; 401 and 405 carry
  `WWW-Authenticate` and `Allow`; `Host` is required on 1.1; no `100 Continue` for 1.0; the
  `Bearer` scheme is case-insensitive; HTTPS uses `tcp::Drained` like TLS on TCP; a huge
  idle timeout no longer overflows `Instant`.

A simplification pass came with it: `h1.rs` queues responses on `FrameWriter` instead of its own
writev queue, a `next` step leaves one exit path for closing, and both front ends share one
accept loop. Measured against the first version (4 alternating rounds, medians), the fixed
server first cost +5 % CPU per request single in flight and +5 % pipelined. Two causes:
a timer armed on every flush, and `FrameWriter::flush` splitting its buffer (which makes it
a shared `Bytes` buffer) even when there was nothing else to write. A flush that completes at
once now arms no timer, and a flush with only the coalescing chunk writes it in place:

| build | 8 × 1, GET 100 B | 8 × 16 pipelined |
|---|---|---|
| first `h1.rs` | 11.22 µs | 1.12 µs |
| fixed, before the two changes | 11.62 µs | 1.15 µs |
| fixed | 11.38 µs | 1.12 µs |

The in-place flush also serves the framed TCP front end (3 alternating rounds, medians):
11.54 → 11.24 µs at 8 × 1 (−2.6 %), 8.13 → 7.98 µs at 64 × 1 (−1.8 %), 1.24 → 1.24 µs at
8 × 16.

Second review round. Fixed:
- The read-buffer shrink tested `BytesMut::capacity()`, which counts only the space past the
  read position. After bodies near a power of two (16 or 32 MiB) it saw ~128 KiB and kept the
  whole allocation: 8 idle keep-alive connections after one 32 MiB body each held 356 MB RSS.
  The buffer is now replaced whenever it held more than 1 MiB (36 MB in the same probe), and
  the lingering close reads into its own small buffer.
- The 30 s first-request cap also ran over the body of an authenticated first request, so a
  slow upload on a fresh connection was cut at 30 s. It now ends with the authenticated head.
- The wait for the next request head counted from when the response was queued, not from the
  end of its flush, so a slow reader of a large response could find the connection closed.
- A read deadline that expires closes without lingering (nothing was answered).
- Two `Host` headers are refused; zero-padded chunk sizes are accepted; HEAD skips the body
  on every path; the last flush is bounded even with no idle timeout.

Simplified: `tcp::Server` and `HttpServer` are one generic `Front<P>` (bind, accessors, accept
and drain written once); `Pending` keeps chunked-only state in `Framing::Chunked`; deadline
helpers merged. A shutdown test that passed even when shutdown did nothing now checks it.
CPU per request against the commit before (alternating rounds, medians): HTTP 8 × 1
12.19 → 12.52 µs (+2.7 %, within the spread of 11.7–13.2), 8 × 16 1.27 → 1.25 µs; TCP 8 × 1
12.34 → 12.12, 64 × 1 8.71 → 8.40, 8 × 16 1.39 → 1.41 µs: neutral, on a noisier box than the
rounds above.

Third review round, `h1.rs` only. No bug of consequence found. The review covered:
- every byte split of pipelined, chunked and Expect requests;
- the exact size limits;
- linear CPU for 1-byte chunks and 1-byte segments;
- 3000 mixed pipelined requests in the way a reverse proxy sends them;
- Node, Bun, Python and curl clients.

Fixed:
- refusals of a HEAD request (400, 413, a malformed chunk) carried their body;
- a stop that arrived while output was at the MAX_OUT cap went unseen until the buffered
  requests ran out; now the next answer closes.

Simplified: the flags the server sets itself (HTTP/1.0, HEAD, keep-alive) moved out of
`Response` into a `Reply` value; one digit parser for decimal and hex; tests table-driven on
exact response bytes (20 tests → 14, stricter).

Not changed, measured: refusing a bare LF in the request head, for consistency with chunk
lines and trailers. RFC 9112 allows a recipient to accept it, and hyper and nginx do. It
would need a scan of every head. A short-circuiting scan cost 7 % of pipelined CPU per
request (1.09 → 1.17 µs), a vectorized one 2 % (1.105 → 1.13 µs). Left out: the risk needs a
proxy in front that keeps a bare LF inside a header value. Everything else in this round
measured the same as the commit before (pipelined 1.10 → 1.09 µs).

## TCP front end: runtime check (2026-12-05)

Is there a faster runtime or library for the framed TCP front end? There is no library
for a custom protocol, only runtimes. A prototype served the same `tcp::dispatch` three
ways, measured with `oxicache-cli bench` (single-key, 128 B, 10 % writes), server on two CPUs:

| server | 8 × 1 | 64 × 1 | 8 × 16 |
|---|---|---|---|
| tokio multi-thread (as shipped) | 12.1–12.5 µs, 115k req/s | 8.3–8.6 µs, 210–220k | 1.37–1.44 µs, 620–675k |
| one current-thread tokio runtime per core, sharing the listener | 6.2–6.9 µs, 131–141k | 5.8–7.4 µs, **145–172k** | 0.86–1.21 µs, 570–650k |
| monoio (io_uring), one ring per core, `SO_REUSEPORT` | 11.5–13.1 µs, 85–95k | 10.5–10.9 µs, 155–158k | 1.34–1.50 µs, 590–625k |

io_uring is no win here, as round 10 predicted: the syscalls it saves are a small share,
and loopback TCP's kernel time stays. Thread-per-core cuts CPU per request where requests
are not pipelined (−45 % at 8 × 1) but loses throughput at 64 × 1. Without work stealing,
connections pile up unevenly on the threads that accept them. That is the next thing to
measure (accept balancing, e.g. one `SO_REUSEPORT` listener per thread or round-robin
handoff) before any change; nothing is kept from this round.

## Round 23: adaptive eviction, CAR with its ghosts in the index (2026-12-06)

The segmented LRU of round 17 fixed what S3-FIFO got wrong here (the `shift` trace, and bytes
per record) but its split is static: 20 % / 40 % / 40 % whatever the workload. This round
replaces it with CAR (Bansal & Modha, FAST '04: ARC's adaptive split between recency and
frequency, on CLOCK queues), under one bar: no worse than the segmented LRU on hit ratio,
memory per record, or CPU. `crates/core/src/slru.rs` became `car.rs` (`shard.rs` since round 25); the policy is described
at its top.

What makes it fit that bar:

- **Ghosts cost no memory.** ARC needs to remember what it evicted. Here an evicted entry's
  index slot keeps its 16-bit tag, a two-bit note and a 45-bit sequence number, with the low
  bit set where an entry address has a zero. The index is 7/16 to 7/8 full, so the slots are
  there. An insert takes an empty slot, else the oldest ghost in the bucket; an insert that
  finds a ghost with its tag consumes it. Only the tag is compared (about one new key in ten
  thousand finds another key's ghost).
- **Lookups got cheaper, not dearer.** Tags are never zero now, so one masked compare tells a
  live entry of the right tag from an empty slot, a ghost and every other entry. A separate
  test of the ghost bit had cost reads 5-14 %.
- **A hit is one flag store, at most twice per stay.** No clock read, no age, and the header
  field for the last access time is gone.
- **Two queues instead of three**, and no rebalancing pass after each write: all moves happen
  at the tail a write is evicting from.

### Hit ratio

Miss ratio, 4M requests after 800k of warm-up, 200 B values, GET then SET on a miss. The four
traces of `bench/hitratio` plus six added this round (`loop`: Zipf plus a scan over the same
150k keys every 200k requests; `decay`: keys popular when new, fading; `lfu`: Zipf(0.7) over
5M keys; `burst` / `burst2`: `onehit` with every one-off key read back once / twice within 8
requests of its write; `queue`: the same, read once 500-5000 requests later). Segmented LRU
(commit `a9a5f34`) → this round, 4 shards:

| items | zipf | onehit | scan | shift | loop | decay | lfu | burst | burst2 | queue |
|---|---|---|---|---|---|---|---|---|---|---|
| 5,000 | 0.469 → 0.402 | 0.806 → 0.727 | 0.732 → 0.685 | 0.753 → 0.740 | 0.732 → 0.685 | 0.629 → 0.615 | 0.955 → 0.900 | 0.538 → 0.491 | 0.416 → 0.369 | 0.538 → 0.508 |
| 20,000 | 0.355 → 0.302 | 0.738 → 0.661 | 0.655 → 0.603 | 0.590 → 0.551 | 0.655 → 0.603 | 0.539 → 0.527 | 0.911 → 0.842 | 0.492 → 0.454 | 0.384 → 0.344 | 0.492 → 0.453 |
| 60,000 | 0.262 → 0.227 | 0.677 → 0.609 | 0.593 → 0.540 | 0.429 → 0.346 | 0.592 → 0.537 | 0.469 → 0.458 | 0.851 → 0.779 | 0.452 → 0.423 | 0.356 → 0.322 | 0.452 → 0.423 |
| 100,000 | 0.220 → 0.197 | 0.647 → 0.596 | 0.568 → 0.551 | 0.338 → 0.245 | 0.568 → 0.551 | 0.437 → 0.424 | 0.812 → 0.754 | 0.433 → 0.419 | 0.342 → 0.317 | 0.433 → 0.419 |
| 119,837 (32 MiB) | 0.205 → 0.183 | 0.637 → 0.582 | 0.567 → 0.512 | 0.310 → 0.246 | 0.567 → 0.512 | 0.426 → 0.422 | 0.796 → 0.732 | 0.426 → 0.407 | 0.336 → 0.309 | 0.426 → 0.407 |
| 240,000 | 0.148 → 0.139 | 0.598 → 0.560 | 0.512 → 0.485 | 0.245 → 0.245 | 0.138 → 0.087 | 0.384 → 0.378 | 0.726 → 0.675 | 0.402 → 0.392 | 0.316 → 0.298 | 0.402 → 0.392 |
| 400,000 | 0.111 → 0.108 | 0.573 → 0.549 | 0.495 → 0.473 | 0.245 → 0.245 | 0.020 → 0.020 | 0.357 → 0.349 | 0.663 → 0.630 | 0.386 → 0.383 | 0.300 → 0.290 | 0.386 → 0.383 |

3-9 % fewer misses averaged over the ten traces, depending on size. Run at nine sizes (the
seven above, and 57,000 and 114,000, where the index is fullest and has fewest ghosts; 60,000
and 119,837 are where it has just doubled and has most) with 1, 4 and 16 shards: 270 cells,
269 at or below the segmented LRU.

Where it is not ahead: `loop` when the cache holds most of everything the trace touches
(350k keys). At 240,000 items on one shard it is 0.087 against 0.083 (with 4 and 16
shards the segmented LRU is at 0.138 and 0.166 there, this policy at 0.087 and 0.088). At
300,000 items on one shard it is 0.040 against 0.034 over 4M requests; over 16M, 0.031
against 0.030 there and 0.013 against 0.011 at 330,000: within 0.002 once the split has
settled, a few scan periods slower getting there. With mixed value sizes (20 B to 3 KB by
key, same byte budgets) every cell was ahead but that one region again (0.047 against 0.040
over 4M requests, 0.038 against 0.037 over 16M).

(Round 24 found a case these traces do not contain, where this round's policy never
recovers, and fixes it.)

### What had to be added to plain CAR

Each row is a version measured against the segmented LRU and what it lost on, at 100,000
items unless a size is given:

| version | result | verdict |
|---|---|---|
| CAR as published: RECENT's target starts at 0 and moves one entry per ghost hit | `shift` at 400k items 0.257 against 0.245: a cache larger than a sliding working set evicts new keys while it learns | target starts at half and moves four entries per ghost hit |
| any hit moves an entry to FREQUENT (CAR's rule) | `burst` 0.476 and `queue` 0.476 against 0.433: every one-off key that is read back is carried into FREQUENT | rejected |
| a new entry's first hit counts half for its first 64 writes | fixes `burst` (0.404); `burst2` 0.356 against 0.342, `queue` unchanged | rejected |
| hits in those 64 writes ignored (LRU-K's correlated reference period) | `burst` 0.404, `burst2` 0.306; `queue` still 0.476 | not enough alone |
| two hits always needed, hits in youth counting as one | never behind, but gives back 15-70 % of the gain: `zipf` 0.207, `scan` 0.549, `lfu` 0.776 | kept as the cautious state of the next row |
| one hit is enough while it pays, learned per shard | the table above | kept |
| ghosts valid for as long as the index holds them | right after the index doubles it remembers more evictions than the shard has entries, and a scan that repeats is taken for a working set: `loop` at 119,837 items 0.577 against 0.567 | a ghost counts for 3/4 of the shard's entries in evictions (ARC keeps 1×; that left `decay` at 0.427 against 0.426 there) |
| youth of 64 writes whatever the queue | a shard of a few large values never lets an entry grow up | 64 writes or a quarter of RECENT, whichever is less |

How "while it pays" is learned. With every one-hit entry moved to FREQUENT, the share found
hit again at FREQUENT's tail was 52-96 % on `zipf`, `onehit`, `scan`, `loop`, `lfu` and
31-83 % on `decay`, against 0-1 % on `burst`, `burst2` and `queue` (and 0-9 % on `shift`,
where moving them still helps at 20k items and makes no difference above). So the threshold
is low, one in 17. The evidence costs nothing: an entry evicted from RECENT with one hit is
marked in its ghost, and its key coming back is a point for; an entry moved to FREQUENT on
one hit is flagged, and leaving FREQUENT hit or not is a point for or against. Tried and
dropped on the way: a counter clamped to ±64 (a run of returns while FREQUENT was the queue
being evicted from flipped it; `burst` at 400k came out 0.383-0.399 run to run; the tallies
are now judged when they hold 256 one-hit entries, and halved, so every 128 after the
first), and moving one in 16 or 64 one-hit entries to FREQUENT as probes while not
admitting them (costs the read-back traces their margin, or learns too slowly).

### Memory and CPU

Memory per record is unchanged: 256 MiB, 4 shards, filled with unique keys until well past
eviction, both engines hold the same items in the same RSS.

| value | items | RSS per item, before | after |
|---|---|---|---|
| 16 B | 3,050,400 | 83.8 B | 83.8 B |
| 200 B | 958,696 | 284.0 B | 284.0 B |
| 1000 B | 228,260 | 1176.7 B | 1175.8 B |

Engine alone, one shard, 16 B keys, 100 B values. Instructions are callgrind's, harness
setup subtracted: 250k SETs drawing from 400k keys into 8 MiB (178k of them evict), then
400k GETs (46k hits), or each SET read back at once.

| work | before | after |
|---|---|---|
| 250k evicting SETs | 906.9M | 816.9M (−9.9 %) |
| 400k GETs | 149.9M | 134.3M (−10.4 %) |
| 250k SETs, each read back | 987.1M | 906.4M (−8.2 %) |

Wall time, ns per key, min / median of 15 alternating runs pinned to one core (reads over 50k
resident keys; writes draw from 400k keys into 8 MiB):

| op | before, 100 B | after, 100 B | before, 1000 B | after, 1000 B |
|---|---|---|---|---|
| SET, evicting | 377.2 / 390.9 | 332.7 / 351.3 | 419.0 / 425.3 | 374.5 / 384.3 |
| 16-key SET batch | 191.5 / 199.0 | 166.0 / 172.5 | 238.0 / 241.2 | 202.1 / 215.7 |
| GET, hit | 50.0 / 51.4 | 45.1 / 45.9 | 48.9 / 51.0 | 44.6 / 45.2 |
| GET, miss | 55.2 / 57.7 | 41.8 / 44.0 | 55.9 / 58.0 | 41.4 / 43.2 |
| 16-key GET batch | 46.5 / 47.6 | 37.1 / 38.1 | 48.3 / 49.3 | 36.1 / 36.7 |

90 % GET / 10 % SET over 2M skewed keys into 64 MiB, 16 shards, best / median of 7
alternating 2 s runs: 2 threads 5.43 / 4.81 → 6.21 / 5.81 Mops/s, 4 threads (all the CPUs of
this VM, so the load generator competes with itself) 7.63 / 6.43 → 8.10 / 6.53.

Misses gain most: a key that is not there is now rejected by the masked compare without
touching an entry more often than before, and the write path lost the rebalancing pass.

Not measured: memcached is not installed on this box, so the memcached columns in
`bench/hitratio/README.md` are round 17's; and the front ends, which this round does not
touch.

Tests: the index's ghosts (left by evictions only, never seen by readers including
concurrent ones, taken oldest first, counted exactly through 300,000 rounds of churn at full
load, dropped by a doubling), and the policy rule by rule (`car.rs`).

## Round 24: a working set that turns over, and review fixes (2026-12-06)

A review of round 23 found a state the policy does not leave. After a skewed phase RECENT's
target is a few percent of the shard, which is right for that phase. If the workload then
switches to keys it has never seen, read in a cycle that takes more than three quarters of
the shard, every key is evicted from the small RECENT long before its turn comes round, and
comes back after more evictions than a ghost counts for (round 23's 3/4 rule). Nothing is
recognised, nothing moves the target, and FREQUENT keeps a shard full of keys nobody reads.
Hit ratio over the last 10 of 60 rounds, one shard, cycle as a share of the entries the
shard holds, after 30 requests per entry of Zipf(0.99) over 20 keys per entry:

| items | engine | 50 % | 70 % | 80 % | 90 % | 97 % |
|---|---|---|---|---|---|---|
| 60,000 (index just doubled) | segmented LRU | 1.000 | 1.000 | 1.000 | 1.000 | 1.000 |
| | round 23 | 1.000 | 1.000 | 0.000 | 0.000 | 0.000 |
| 57,000 (index full) | segmented LRU | 1.000 | 1.000 | 1.000 | 1.000 | 1.000 |
| | round 23 | 1.000 | 1.000 | 1.000 | 1.000 | 0.000 |

None of round 23's ten traces switches from a skewed phase to a cycle that nearly fills the
cache, so its matrix did not show this.

### The fix

Counting ghosts for longer (ARC's one shard's worth) covers the roomy index but not the full
one, where a ghost lasts a seventh of that: recovery took 14-46 rounds at 57,000 items, and
`decay` was already the reason for 3/4. What was tried on top of it, each against the
segmented LRU:

| version | result | verdict |
|---|---|---|
| a ghost hit moves the target by 2^(age / ghosts held), for the ghosts that did not survive to be counted | recovers in 2-5 rounds; `loop` at 114k items, 16 shards 0.571 against 0.568 | rejected |
| the same capped at 4× or 8× | no trace behind at the two sizes run (57k, 114k); 4-40 rounds in the full index | too slow |
| the step doubles with each run of 8 ghost hits from the same queue | recovers in 2-3 rounds; `zipf`, `onehit`, `lfu`, `burst` give back most of round 23's gain, several cells behind | rejected |
| a jump when ghosts come back to a shard with hardly a hit in it | during a 150k-key scan with no reads, new keys match old ghosts by their 16-bit tag often enough to trigger it: `scan` at 60k 0.598 against 0.592; with that excluded, one run in ten to thirty of a 1,781- or 3,562-entry shard still took 9-48 rounds, because in a full index hardly a ghost of that age survives at all | not on ghosts |
| two witness keys per shard | below | kept |

While RECENT is evicting keys that were never read, the shard remembers two of them by
their full hash (under 100 bytes per shard with the counters): the first 64 evictions into
such a run, the second 64 later, each replaced after as many evictions as the shard has
entries. A witness written again says how long the cycle is. When two in a row come back
from the same distance (within 1/32), the cycle fits the shard, and the shard had under one
hit to two evictions between them, RECENT's target is raised to hold the cycle. A scan's
keys do not come back; a cycle beside keys that are still being read is left to the ghosts;
a cycle longer than the shard cannot be kept and is left alone. There is a test for each in
`car.rs`, and the first fails with the rule switched off.

(Round 25 found that "left to the ghosts" is the same stall again, and replaced the two
conditions on hits with more witnesses.)

The same harness after the fix (hit ratio over all 60 rounds, and the first round, counted
from 0, with 99 % hits):

| items | engine | 20 % | 50 % | 70 % | 80 % | 90 % | 97 % |
|---|---|---|---|---|---|---|---|
| 60,000, 1 shard | segmented LRU | 0.983, 1 | 0.983, 1 | 0.983, 1 | 0.958, 3 | 0.949, 4 | 0.948, 4 |
| | this round | 0.967, 2 | 0.967, 2 | 0.965, 3 | 0.946, 4 | 0.948, 4 | 0.950, 3 |
| 57,000, 1 shard | segmented LRU | 0.983, 1 | 0.983, 1 | 0.983, 1 | 0.958, 3 | 0.949, 4 | 0.948, 4 |
| | this round | 0.983, 1 | 0.972, 2 | 0.952, 3 | 0.952, 3 | 0.941, 4 | 0.954, 3 |
| 57,000, 16 shards | segmented LRU | | 0.983, 1 | 0.983, 1 | 0.958, 3 | 0.949, 4 | |
| | this round | | 0.975, 2 | 0.957, 4 | 0.948, 6 | 0.950, 6 | |
| 5,000, 1 shard | segmented LRU | 0.983, 1 | 0.983, 1 | 0.983, 1 | 0.958, 3 | 0.947, 4 | 0.948, 4 |
| | this round | 0.969, 2 | 0.967, 3 | 0.966, 3 | 0.948, 4 | 0.950, 3 | 0.951, 3 |

Thirty-two runs of a 3,562-entry shard with a full index and a 97 % cycle all reached 99 %
in round 3. What is left is a trade, not a stall: a cycle the segmented LRU keeps on first
sight (up to about 70 % of the shard) costs this policy one or two more rounds of misses,
because a key has to come back before it is kept. Keeping new keys on sight is what would
give up the scan results: the segmented LRU loses its hot set to a scan with no reads in it,
and this policy does not (`scan` and `loop`, 0.60 against 0.66 at 20k items).

### Hit ratio with the new trace

`turn` is added to `bench/hitratio`: 300k requests of Zipf(0.99) over 1M keys, then a set of
new keys read in a cycle eight times, the set being 4.5k, 18k, 52k, 90k then 216k keys.
Segmented LRU → this round, miss ratio as in round 23 (1 / 4 / 16 shards where they differ):

| items | turn |
|---|---|
| 5,000 | 0.851 → 0.830 / 0.831 / 0.833 |
| 20,000 | 0.825 → 0.809 / 0.809 / 0.810 |
| 57,000 | 0.741 → 0.730 / 0.734 / 0.727 |
| 60,000 | 0.744 → 0.734 / 0.734 / 0.727 |
| 100,000 | 0.590 → 0.565 / 0.568 / 0.565 |
| 114,000 | 0.563 → 0.561 / 0.560 / 0.559 |
| 119,837 | 0.566 → 0.562 |
| 240,000 | 0.213 → 0.182 |
| 400,000 | 0.139 → 0.141 |

The other ten traces were run again at all nine sizes and three shard counts and are where
round 23 left them, within the 0.005 that hash seeds move a cell between runs (two cells
move more than that from run to run in either version: `scan` at 114k items on one shard
comes out 0.518 or 0.551, and `lfu` at 57k on 4 shards 0.795 to 0.811). With `turn` that is
297 cells, 293 at or below the segmented LRU. The four behind: `loop` at 240k items on one
shard, 0.087 against 0.083 as before, and `turn` at 400k items at each shard count, 0.141
against 0.139, which is the one more round described above. Averaged over the eleven traces
it is 3-8 % fewer misses depending on size. The nearly-fits `loop` cases of round 23 and the
mixed value sizes were run again too and are unchanged (300k items: 0.040 against 0.034 over
4M requests, 0.031 against 0.030 over 16M; mixed sizes ahead in every cell, `turn` included,
but `loop` at the 400k budget, 0.047 against 0.040).

### Smaller things from the review

- **A hit could undo the writer.** A reader records a hit by loading the flags and storing
  them back with a bit set. `YOUNG` and `ONCE`, which only the writer changes, were in the
  same byte, so a store computed before the writer ended an entry's youth put the bit back,
  and an entry in FREQUENT with `YOUNG` set can never count a second hit. The review saw up
  to 7 such entries at once with three readers aimed at the key being written, none in 6M
  writes otherwise. The two bits are now in a byte of their own (`stage`, one of the header's
  four spare bytes) that readers only load.
- **Tiny queues.** In a RECENT of fewer than four entries no entry ever stopped being young,
  so two hits did not count; and when a short RECENT shrank, the quarter mark jumped over
  entries that then stayed young to the tail. Youth is now one write at least, and the
  entries the mark jumps over grow up with it.
- **One-hit tallies.** An entry evicted with one hit because a sweep had reached its bound
  while one-hit entries were being admitted left a ghost that could count as wanted without
  having been counted as seen. Both are counted now.

### Memory and CPU

Measured as in round 23, on a different host (absolute times are not comparable with that
round's; before and after here are the segmented LRU and this round, run alternately).
Memory per record is the same: identical item counts, 83.8 / 284.0 / 1176.0 B of RSS per
item at 16 / 200 / 1000 B values against 83.8 / 284.1 / 1176.9.

| work | segmented LRU | round 23 | this round |
|---|---|---|---|
| 250k evicting SETs | 907.8M | 816.9M | 823.9M (−9.2 %) |
| 400k GETs | 149.9M | 134.3M | 135.0M (−10.0 %) |
| 250k SETs, each read back | 982.8M | 906.4M | 912.1M (−7.2 %) |

The witness compare, the second flag byte and the counters cost under 1 % of a write. Wall
time on this host swings by 15 % between rounds of the same run, so only the medians say
anything: over 41 alternating rounds at 100 B and 25 at 1000 B this round's median is below
the segmented LRU's on all five operations at both sizes (SET 872.7 against 999.3 ns and
847.6 against 936.9; GET hit 139.0 against 147.9 and 141.1 against 170.9; GET miss 147.1
against 178.4 and 135.4 against 189.7). The minima agree on seven of the ten; the others
are SET at 1000 B (+0.3 %), the 16-key SET batch at 100 B (+11 %, and −4 % in a 15-round
run before it) and GET hit at 100 B (+9 %, and +2 % in that run; −6 % and −10 % by median).
90 % GET / 10 % SET, 16 shards, best / median of 9: 2 threads 3.24 / 2.97 → 3.48 / 3.30
Mops/s, 4 threads 4.75 / 4.55 → 5.28 / 5.03.

### Simplification, and the deadline in one word

Two changes after the fixes that alter no decision.

A simplification pass: the index has one removal function, which leaves a ghost when given
a note, instead of two; the replacement step reports whether it made room and counts its
own evictions, instead of returning a three-way result for the caller to count; and the
bench tool's trace generators that differed in a parameter are merged.

The deadline is one 64-bit field of the header instead of a byte and a word put together
on every read. The header is still 32 bytes and now has no spare ones (it had three); the
deadline is still clamped to 40 bits, so its top three bytes are there if a field is ever
needed.

Checked three ways. Nine replays (the patterns of `zipf`, `onehit`, `scan`, `burst`, `queue`
and `turn` on one shard of 600 to 20,000 entries, and mixed value sizes) end with the same
entries in the same queues with the same flags, and the same target, tallies, ghost and
eviction counts, compared by hash before and after each change. The bench tool's eleven
traces are bit-identical. And instructions, counted with the key hash's seed fixed: with
the per-process random seed the same binary varies by ±0.4 % from run to run on a million
SETs, which is more than either change, and with it fixed the counts repeat exactly (they
are a little higher than the table's, which had the random seed).

| work | after the fixes | simplified | deadline in one word |
|---|---|---|---|
| 1M evicting SETs | 4,028.1M | 4,023.1M (−5 per SET) | 4,020.1M (−3 per SET) |
| 400k GETs | 133.91M | 133.91M | 133.81M (−2 per hit) |
| 1M SETs, each read back | 4,374.1M | 4,369.1M | 4,364.1M |

Both are under 0.15 %: worth having for the code, not for the speed.

Not measured, as in round 23: memcached, and the front ends.


## Round 25: a second review, and a cycle kept in a busy shard (2026-12-06)

A second review of the policy, and a second simplification pass, both on the code as round
24 left it.

### The stall was still there

Round 24's rule raised RECENT's target for a cycle only in a shard with under one hit to two
evictions, and only on witnesses evicted since the last hit. It called everything else "left
to the ghosts", and in a full index the ghosts cannot do it: that was round 24's own finding.
The review showed two ordinary ways of having hits in the shard, each of which brought the
stall back. Hit ratio on the cycle's keys over 60 rounds, one shard, round 24's harness:

- **Keys that are still being read.** One popular key of the old phase read with every key
  of the cycle (a two-key GET): 0.000 for cycles of 80 to 97 % of the shard, against 0.945
  to 0.958 for the segmented LRU.
- **A few of the cycle's own keys read back.** After a `burst` phase, with 2 or 4 keys of
  each round read once right after their write: 0.000 at 80, 90 and 97 % in a 5,000-entry
  shard. With none read back it recovered in two or three rounds.

The test round 24 wrote for the first case asserted the stall.

### The rule without a condition on hits

What says "cycle" is that keys come back from the same distance, and that does not depend
on what else the shard serves. So the two conditions on hits are gone and there are more
witnesses instead:

- The shard remembers four of the keys RECENT evicts, by hash, taken at least 64 evictions
  apart; a witness that has not come back after as many evictions as the shard has entries
  is replaced.
- When three in a row come back from the same distance (within 1/32), and that distance
  with what RECENT holds is no more than the shard's entries, RECENT's target is raised to
  the cycle and 1/32 more.

Three returns, because one or two from one distance happen by chance among keys drawn from
a popularity curve; two witnesses needing two returns scored the same or slightly worse
over the matrix below. A scan's keys do not come back, and a cycle longer than the shard
is rejected by the last condition, as before.

The review's cases after the change, segmented LRU → this round (the range is over none, 2,
4 and all of a round's keys read back):

| case | items | 50 % | 80 % | 90 % | 97 % |
|---|---|---|---|---|---|
| popular key alongside | 5,000 | 0.983 → 0.968 | 0.959 → 0.950 | 0.945 → 0.952 | 0.948 → 0.953 |
| | 57,000 | 0.983 → 0.973 | 0.958 → 0.958 | 0.949 → 0.958 | 0.948 → 0.958 |
| | 60,000 | 0.983 → 0.967 | 0.958 → 0.964 | 0.950 → 0.959 | 0.947 → 0.965 |
| | 57,000, 16 shards | | 0.959 → 0.957 | 0.949 → 0.956 | |
| after `burst`, keys read back | 5,000 | | 0.983 → 0.973-0.974 | 0.983 → 0.971-0.972 | 0.950 → 0.971-0.972 |
| | 57,000 | | 0.983 → 0.981-0.982 | 0.980 → 0.973-0.980 | 0.943 → 0.973-0.978 |

Every case reaches 99 % hits in round 2 or 3 (4 or 5 on 16 shards). Where it is
behind, it is by the round or two a key takes to come back before it is kept, which is
round 24's trade and is what keeps a scan out.

Round 24's own table, run again: within 0.002 of that round's for cycles of half the shard
or less, and above it from 70 % up (60,000 items at 80 / 90 / 97 %: 0.963 / 0.964 / 0.954,
from 0.946 / 0.948 / 0.950; 57,000 items: 0.960 / 0.963 / 0.965, from 0.952 / 0.941 /
0.954).

### Sixteen shards, and something that is not the policy

On 16 shards with a popular key alongside and a cycle of 97 % of the entries, most runs end
at 0.96 and reach 99 % in round 3. About one in ten ends lower, between 0.52 and 0.94; so
does the segmented LRU, less often in these runs (0.827 twice in 72).

It is not the policy. The shard is picked by the top bits of the key's hash, and for keys
that share a prefix and count up, some hash seeds spread them unevenly:

| keys | seeds with a shard over 105 % of its share | worst shard |
|---|---|---|
| `user:{i}`, 200k keys, 16 shards, 800 seeds | 2.5 % | 137 % (the emptiest 65 %) |
| `k:{hex}`, the harness's keys | 1.0 % | 113 % |
| the counter in the middle of the key, or random keys | none | 104 % |

For the harness's 55,282-key cycle, 13 % of 24,000 seeds left at least one shard with more
keys than it holds, up to eight of the sixteen (one shard had 146 % of its share, another
54 %). The unevenness goes with the hasher's secrets, which are drawn once per process, so
a process has it or does not, whatever seed each cache in it draws. In these runs they came
unevenly: 5 of the first 20, then 1 of 50, then 8 of 60.

A shard given more of the cycle than it holds cannot keep it, under either policy. Dumped
shard by shard, every degraded shard was one with more keys than entries, and every shard
at or under 100 % recovered. On one shard, with 16 keys or more over, both policies score
0.000; with one key over, this round holds 0.89 (3,562 entries) or 0.955 (57,000) and the
segmented LRU 0.000.

Not changed in this round: it predates the policy work. Round 26 takes it up, and finds
that the shard is one of three fields of the hash with the fault.

### A trace for it

None of the eleven traces has a cycle beside other traffic, which is how the stall got
through round 24's matrix. `busy` is added to `bench/hitratio`: `turn`, with the Zipf
requests going on while the set is read, one before each key of the cycle. Segmented LRU →
this round (1 / 4 / 16 shards where they differ):

| items | busy |
|---|---|
| 5,000 | 0.703 / 0.704 / 0.706 → 0.631 / 0.634 / 0.642 |
| 20,000 | 0.639 / 0.640 / 0.640 → 0.575 / 0.576 / 0.578 |
| 57,000 | 0.569 → 0.534 / 0.535 / 0.536 |
| 60,000 | 0.566 / 0.566 / 0.567 → 0.522 / 0.522 / 0.523 |
| 100,000 | 0.481 / 0.480 / 0.480 → 0.449 / 0.448 / 0.448 |
| 114,000 | 0.460 / 0.460 / 0.461 → 0.400 / 0.392 / 0.407 |
| 119,837 | 0.461 / 0.461 / 0.460 → 0.321 / 0.321 / 0.322 |
| 240,000 | 0.239 → 0.250 / 0.249 / 0.249 |
| 400,000 | 0.212 → 0.209 / 0.209 / 0.210 |

Ahead by 0.03 to 0.14 at seven sizes, level at 400k, and behind at 240k. That one is the
trade again, on the 90k-key set, which is 37 % of the cache there: the segmented LRU keeps
new keys on first sight and misses the set for one round; this policy wants a key to come
back first and misses it for about 1.6 (measured in windows of 200k requests: the set's
keys miss in 1.00 and 0.48 of two windows against 0.86 and 0.00), and wins part of it back
on the Zipf keys (0.19 against 0.20).

### The matrix again

All eleven earlier traces at nine sizes and three shard counts, 297 cells: 293 at or below
the segmented LRU, and the same four behind as in round 24 (`loop` at 240k items on one
shard, 0.087 against 0.083; `turn` at 400k at each shard count, 0.141 against 0.139).
Averaged over the traces: 6.1, 7.3, 6.8, 8.2, 6.5, 5.2, 7.4, 5.8 and 2.8 % fewer misses,
smallest size to largest. The ten traces of round 23 are where they were. `turn` moved
where a set nearly fills the cache (1 / 4 / 16 shards, round 24 → this round):

| items | turn |
|---|---|
| 57,000 | 0.730 / 0.734 / 0.727 → 0.725 / 0.721 / 0.724 |
| 60,000 | 0.734 / 0.734 / 0.727 → 0.727 / 0.727 / 0.725 |

These cells depend on the hash seed more than the others, because a witness that will
never come back holds its slot for a shard's worth of evictions, and how old the four are
when the set arrives decides how soon three of the new keys are remembered. Eight runs at
57,000 items: 0.719 to 0.742 on one shard, 0.720 to 0.725 on four, 0.723 to 0.726 on
sixteen; round 24's rule gave 0.730 to 0.742, 0.732 to 0.737 and 0.726 to 0.729. The
segmented LRU is at 0.741, so one run in eight on one shard was behind it by 0.001 (and one
single run before those came out at 0.746); with round 24's rule it was the same one in
eight.

### Smaller things

- **Young for ever, again.** An overwrite leaves the old entry dead in its place and puts
  the new one at the back, so the young entries are not always the last so many of the
  queue, and the walk from a mark that round 24 used could pass one by: young to the tail,
  never counting a second hit. The queue now counts how many of its last entries may be
  young and walks exactly those.
- **The two suspicions round 24 left open.** The one-hit score does lean against when
  FREQUENT is empty: an entry moved there is the next to leave it and counts as unwanted.
  Leaving those out changes the decision less often (85 flips to 16 at 1,000 items) and
  the miss ratio by at most 0.0003 over three seeds, so it stays, with a note where the
  score is kept. And an entry the index displaces is handled correctly.
- **Tests.** One for each of the review's cases, for a cycle that cannot fit, for the
  witnesses' spacing and lifetime, and for what the review found untested (the one-hit
  tally at the sweep bound, expired entries leaving no ghost on any path, room made beyond
  expired tails). Seven deliberate breakages of the rule and of those paths each fail one.

### Simplification and names

No decision changes in either: a replay of twenty scenarios (about six million operations,
shards of 3 to 20,000 entries, every trace's pattern and mixed sizes) ends in the same
state, compared by hash, before and after each.

The shard's capacity moved into the queues' state, which took an argument off four
functions; two one-use helpers are inlined; the index lost a `Default` nothing used. Then
names: `car.rs` is `shard.rs` (it holds the shard, its queues and the entry layout; the
policy is part of it), the queues' field, the youth and tally functions and a stage bit are
named for what they do, and a queue has a front and a back, with "tail" kept for the
policy's word for the next entry to leave.

The pass also measured what each rule is worth, by switching it off, over 55 cells of
trace and size, on the code as round 24 left it:

| rule | without it |
|---|---|
| the bound on one replacement's sweep | hit ratio the same (0.012 % fewer misses in total), but the write that follows every entry being read twice holds the mutex for 1.3 ms at 100k entries and 11.2 ms at 1M, against 57-61 µs with it |
| a ghost hit moving the target by four entries, not one | 0.18 % more misses |
| the target starting at half, not at none | 0.22 % more misses |
| round 24's witnesses | the traces barely move: on `turn` the rule fired at 5k and 20k items only, where the score was slightly better without it (0.8296 → 0.8293, 0.8089 → 0.8030), and never at 57k, 100k or 240k on one shard |

So nothing committed showed what the witnesses are for, which is the other reason for
`busy`.

### Memory and CPU

Memory per record is unchanged: the same item counts, 83.8 / 283.9 / 1175.8 B of RSS per
item at 16 / 200 / 1000 B values against 83.8 / 284.0 / 1176.7 for the segmented LRU.

Instructions, with the hash seed fixed as in round 24's last table:

| work | round 24 | this round |
|---|---|---|
| 1M evicting SETs | 4,020.1M | 4,026.1M (+6 per SET) |
| 400k GETs | 133.81M | 133.81M |
| 1M SETs, each read back | 4,364.1M | 4,363.4M |

Four witness compares on a new key instead of two: 0.15 % of an evicting SET, against the
9 % that round 23 took off it. Reads are untouched.

Not measured, as in round 23: memcached, and the front ends. Wall time was not measured
again; the instruction counts are the evidence that it has not moved.


## Round 26: the key hash, finished (2026-12-06)

Round 25 found processes in which some shards are given more keys than others, and left it.
This round finds why, finds the same fault in two more places, and fixes all three with one
multiply.

### What the hasher leaves undone

For a key of at most 16 bytes, `rapidhash::fast` reads the first and the last eight bytes,
xors one with a secret and the other with the seed, multiplies them to 128 bits and returns
the low half xored with the high half. That is the whole hash: the library calls this
flavour non-avalanching, and its `quality` flavour mixes twice more.

Keys that share a prefix and count upwards leave one factor alone and change the other in
a few bits (a digit is four bits of a byte). The product is then close to a sum of one step
per digit, a lattice, and whether a lattice falls evenly on sixteen shards or on a table's
buckets depends on the secret it was multiplied by. The secrets are drawn once per process.

### Measured over secrets

3,000 sets of secrets and seed, drawn as the library draws them (mixed 64-bit words), 100k
keys of each shape, 16 shards, buckets sized for three keys each. "Uneven" is past what
chance gives in any of the 3,000: a shard over 106.5 % of its share, or bucket counts whose
variance is over 1.05 times their mean (1.0 for a random hash; random keys reach 1.019).

| keys | secrets with an uneven shard | busiest shard | with uneven buckets | worst variance / mean | pairs of keys with one whole hash |
|---|---|---|---|---|---|
| `user:{i}` | 0.9 % | 120 % | 21 % | 2.3 | 0 |
| `k:{hex}` (the harnesses' keys) | 1.2 % | 160 % | 26 % | 3.0 | 0 |
| `k{i}` | 1.1 % | 122 % | 9 % | 2.4 | 81 on average |
| `{i}` | 1.1 % | 153 % | 2 % | 2.5 | 88 on average |
| `tenant:42:session:{i}` | 1.2 % | 138 % | 25 % | 4.9 | 0 |
| `item:{i:012}` | 0.4 % | 108 % | 0.03 % | 1.6 | 0 |
| a u64 counter, little / big endian | 0.9 % / 1.4 % | 126 % / 186 % | 7 % / 26 % | 2.8 / 4.0 | 0 |
| 40 bytes ending in a counter | 1.0 % | 214 % | 27 % | 3.9 | 0 |
| 100 bytes ending in a counter | 1.4 % | 140 % | 20 % | 2.6 | 0 |
| a counter at the head or in the middle, or random keys | 0 | 105 % | 0 | 1.02 | 0 |

Three faults, not one:

- **Shards.** About one process in a hundred gives some shard more than its share for as
  long as it runs, up to twice. On 256 shards 1.2 % of the samples have a shard over 130 %,
  and the worst has 318 %.
- **Buckets.** In one process in eight the same lattice crowds some buckets of the index.
  This costs displacement work and not keys: 200k keys in a 256 MiB cache, which they do
  not come near filling, lost none in 1,500 runs.
- **Whole hashes.** Keys under eight bytes are read as two overlapping four-byte words, and
  the length is added to the seed, so a key and another one byte longer can cancel exactly:
  `k14766` and `k147766` in one of the processes looked at, and 81 pairs per 100k such
  keys on average, at least 7 under every seed. Lookups compare whole keys, so nothing is
  wrong; the pair shares a shard, both buckets and a tag for good, and one's ghost is the
  other's.

In the cache itself, with 5 % more room than 200k keys take over 16 shards, 17 of 1,500
runs (300 processes, five key shapes) evicted keys that all fit: 31,727 of them in the
worst (`k:{hex}`).

There is another side to it. With most secrets the lattice is *more* even than chance, if
the keys are every id of a range:

| keys, 16 shards, 1,500 secrets | busiest shard over its share: median / 99th / worst, before | after |
|---|---|---|
| every `user:{i}` of 100k | 0.9 % / 6.8 % / 18.5 % | 2.1 % / 4.1 % / 4.7 % |
| a random half of 200k | 1.8 % / 6.1 % / 12.2 % | 2.2 % / 4.0 % / 4.8 % |
| a random tenth of 1M | 2.1 % / 4.1 % / 14.6 % | 2.1 % / 4.0 % / 5.1 % |

A benchmark that writes keys 0 to N sees the left column's median. A cache holding the
part of a key space that is in use sees the bottom row: no gain, and the bad tail.

### Candidates

Instructions per GET are callgrind's, hash seed fixed, 334.3 before. The fields are over
39,000 samples (13 shapes, 3,000 secrets), except the first row's, which is from 800.

| | per GET | shards | buckets | tags | whole-hash pairs |
|---|---|---|---|---|---|
| shard index from the hash times an odd constant | +1.0 | even | variance / mean still to 1.78 | to 11 times the expected collisions | stay |
| the hash times the constant, high half xored into the low | +4.0 | even | even | even but for those pairs | stay |
| the same with the key's length added first | +6.1 | even | even | even | none |
| the hash times the constant to 128 bits, halves xored | +3.0 | even | even | even but for those pairs | stay |
| **the same with the key's length added first** | **+4.0** | even | even | even | none |
| `rapidhash::quality` | +10.0 | even | even | even | none |

"Even" is no uneven sample in 39,000, with the worst busiest shard at 105.5 to 106.1 % and
the worst bucket variance at 1.022 to 1.026: what random keys give (105.6 %, 1.019). The
five full remixes cannot be told apart by any of it.

Taken: the length added, one 64x64 multiply by 2^64/φ to 128 bits, and the halves xored
(`spread` in `lib.rs`). It is the last step of the library's own `quality` flavour, without
the multiply before it. Every bit of the result depends on every bit of the hasher's
output, which the xor-shift form cannot say of its tag or its bucket bits. It is not a
bijection of the 64-bit hash; in 3.9 billion keys it made no two hashes equal that were
not.

The hash is the one the index and the entry header keep, so nothing else changed.

### What it costs

| instructions, hash seed fixed | before | after |
|---|---|---|
| per GET, 1 shard / 16 shards | 334.28 / 334.36 | 338.29 / 338.35 (+4.0, 1.2 %) |
| per evicting SET | 3,319.4 / 3,314.9 | 3,301.6 / 3,300.8 |
| per SET read back | 3,644.1 / 3,637.9 | 3,656.5 / 3,647.0 |

A SET runs the same four instructions more. Its totals move by half a percent either way
because every key now sits in another bucket, so the displacement walks differ: one seed's
noise, not a saving.

Wall time could not be resolved on this machine: six alternating runs of five rounds gave a
GET hit 84.0, 79.7 and 80.6 ns (before, the xor-shift form, `quality`) with the unchanged
control engine moving between 86 and 98 ns in the same runs. The form taken was not timed;
the instruction counts are the evidence.

### What it changes

Keys that fit are kept: the 5 %-spare fill above evicts in none of 1,500 runs, where it
did in 17.

The matrix of rounds 23 to 25 is where it was: 297 cells, the same four behind the
segmented LRU by the same amounts (`loop` at 240k on one shard, `turn` at 400k), mean
misses against it within 0.1 points at every size. Four cells moved by more than 0.0045
from the run they are compared with. `lfu` at 57k on four shards is at 0.810, inside the
0.795 to 0.811 that runs of unchanged code had shown. Three `turn` cells are lower, which
is better: 0.719 and 0.725 at 57k on one and four shards, inside their earlier ranges, and
0.724 at 60k on four shards, 0.003 under the lowest earlier run. The 24 oxicache cells of
`bench/hitratio`'s table are the same to three places.

Round 25's cycle on 16 shards (55,282 keys, 97 % of the entries, a popular key alongside),
400 processes each way:

| | mean | median | ends under 0.955 | under 0.85 | worst | 5th percentile |
|---|---|---|---|---|---|---|
| before | 0.943 | 0.960 | 11 % | 5.5 % | 0.557 | 0.794 |
| after | 0.943 | 0.959 | 43 % | 0.5 % | 0.835 | 0.897 |

The mean has not moved and the shape has. The runs that lost a fifth or more are gone,
and four runs in ten now end a little short where one in ten did. That is chance, and it
was owed: 55,282 keys dealt at random to 16 shards of 3,562 entries put more keys than
entries in at least one of them 39 % of the time (each shard's count is 3,455 give or take
57). The old hash paid less because the harness's keys are consecutive numbers. With a
random one of every ten ids instead, 200 processes each way:

| | mean | ends under 0.955 | under 0.85 | worst |
|---|---|---|---|---|
| before | 0.940 | 41 % | 1.0 % | 0.579 |
| after | 0.942 | 42 % | 0.5 % | 0.816 |

So the trade is: for 1.2 % of a GET's instructions, no process starts with a shard, a
bucket or a pair of keys the hash has set against it; and a cache filled with every key of
a consecutive range loses the better-than-chance split it had in nine processes of ten.

### What is left

Chance itself. A shard's share of the keys varies by one part in the square root of their
number: 1.7 % at 3,500 keys a shard, 0.1 % at a million. A cycle or a working set that
needs the last 3 % of a small sharded cache will find one shard short of it, under any
hash. Shards lending each other budget would end that, and the imbalance popular keys
cause as well; it was not looked at here.

Two tests hold the fix, and fail without it: `user:{i}` keys under secrets that gave one
shard 136 % of its share and another 64 %, which must now land within 6.4 % of even; and
100k `k{i}` keys, which must get 100k hashes.

## Round 27: against memcached under load (2026-12-07)

A run of both servers in containers (256 MiB, four partitions or threads, 254-byte values)
put oxicache behind memcached in three places that the earlier rounds had not measured:

| | oxicache | memcached |
|---|---|---|
| memory under load | 310–321 MiB | 266–267 MiB |
| p99.9, 16 connections × 32 in flight, 30 % writes | 4.9 ms | 2.4 ms |
| median, 64 connections × 1 in flight | 203 µs | 173 µs |

The first two were one defect in the engine, older than the CAR policy. The third was the
front end.

### Dead entries held until a sweep

An entry was held by the index and by its queue slot. Overwriting or deleting it released
its budget at once, but the slot kept the allocation until the slot reached the front of
its queue, or until dead entries added up to a quarter of the budget; then one write walked
every slot of the partition under the lock. A 64 MiB partition of 195,083 entries under
overwrites held 81.9 MiB and freed 16 MiB (48,770 entries) in one write of 6 ms.

An entry now knows its slot: the low 24 bits of the slot's sequence number sit beside the
deadline in the same header word (the deadline check is a load and a shift). Removing an
entry empties its slot, so the memory is free when readers are done with it. An overwrite
puts the new entry in the old one's slot. A queue is compacted only when deletes have left
most of its slots empty, which costs eight bytes a hole until then.

| 64 MiB partition, 3M overwrites | before | after |
|---|---|---|
| peak resident memory | 81.9 MiB | 65.1 MiB |
| slowest write | 6.1–6.5 ms | 0.4–0.9 ms |

What it changes in the policy: an overwritten entry used to go to the back of its queue
with its flags; it now stays where it is and the write counts as a hit. Of the twenty
replay fingerprints the eighteen without overwrites or deletes are bit for bit the same.

### One event loop per thread

The binary served connections on tokio's work-stealing runtime, where one thread polls the
sockets for all: a request usually woke a second thread, and a connection's state moved
between cores. `Workers` is a set of threads with an event loop each; the accept loop gives
every connection to the next in turn and it stays there, which is what memcached's worker
threads do. Server held to two CPUs, load generator on two others, 64 connections with one
GET in flight each:

| | requests/s | median | server CPU per request |
|---|---|---|---|
| shared runtime | 197–214k | 290–316 µs | 9.0–9.8 µs |
| one loop per thread | 283–293k | 195–208 µs | 6.5–6.7 µs |

### Retired entries, sixteen at a time

Every small write flushed its retired entry through the epoch collector: 1,700 of an
overwrite's 2,900 instructions. Small retirements now wait for sixteen. One thread: an
overwrite 496 → 381 ns, an evicting write 613 → 484 ns.

### Against memcached 1.6.24

Same machine, each server on two CPUs with two threads, the generator on the other two,
three rounds each, 400k keys. The machine is shared: the same build moved by up to 20 %
between rounds, so ranges are given.

| | oxicache | memcached |
|---|---|---|
| 64 × 1, reads: requests/s | 252–314k | 263–278k |
| 64 × 1, reads: p99 | 385–460 µs | 569–653 µs |
| 64 × 1, reads: server CPU per request | 6.4–7.8 µs | 7.1–7.5 µs |
| 64 × 1, 30 % writes: requests/s | 278–315k | 255–285k |
| 64 × 1, 30 % writes: p99 | 353–393 µs | 530–578 µs |
| 1 × 1: requests/s | 25.4–27.1k | 25.0–27.3k |
| full 256 MiB cache, 30 % writes, four threads: memory | 260–261 MiB | 266 MiB |

With one request in flight per connection both servers make one receive and one send per
request, and the kernel is four fifths of the cost (oxicache 1.4 µs user and 5.2 µs system
per request, memcached 1.8 and 5.6). That is the floor for this shape short of `io_uring`:
the median at 64 connections is level with memcached's and the single-connection row is
the kernel's, not either server's. Pipelined loads are not in the table: this generator
got 330–377k requests/s from memcached's text protocol at 32 in flight, far under what a
tuned memcached client gets, so the row would not be a fair one.

## Round 28: no shared write on a GET hit (2026-12-09)

Two writes every GET made to lines other threads also write, found while looking at
read-side contention. Engine microbenchmark: 4 KiB values, 4 vCPUs, best of 5, million
GETs/s. "Borrow" is the entry used under the epoch pin; "+clone" also takes and drops a
reference, as the TCP front end does for every hit of 1 KiB or more.

| | 1 thread | 2 threads | 4 threads |
|---|---|---|---|
| one hot key, single GETs, borrow | 21.95 | 11.84 | 12.07 |
| one hot key, single GETs, +clone | 18.04 | 14.32 | 4.45 |
| one hot key, 16-key batches, borrow | 49.00 | 78.84 | 113.42 |
| one hot key, 16-key batches, +clone | 28.33 | 14.33 | 11.65 |
| 20k keys, 16-key batches, borrow | 18.68 | 31.11 | 64.27 |
| 20k keys, 16-key batches, +clone | 17.38 | 29.57 | 53.55 |

### Hit and miss counters per thread

`get_in` added one to its shard's `get_hits` on every call; `get_many` and `del_many` once
per batch. Under a hot key every reader wrote that line, and with keys spread evenly the
line a GET wrote was usually last written by another thread. The GET and DEL counters now
sit on 128-byte stripes, one per thread (by a number each thread takes once), summed by
`Cache::stats`. Evictions and expiries are counted under the shard mutex and stay on the
shard.

| 4 threads, borrow, two rounds | before | after |
|---|---|---|
| one hot key, single GETs | 12.0–15.8 | 64.6–82.1 |
| 20k keys, single GETs | 19.3–22.6 | 29.7–31.0 |
| 20k keys, 16-key batches | 64.3–75.8 | 79.7–84.5 |

One thread is unchanged: 8.91 against 8.99 and 48.1 against 48.4 million/s, means of six
alternating pairs.

### Tried and held back: large values written while the pin holds

The reference a large value takes is on the entry header, the line every reader of the
key loads. A version that queued the body by address, wrote the burst with a
non-blocking `writev` before the burst's epoch pin dropped, and took a handle only on
what the socket did not take at once, was measured through the server (two CPUs each for
server and `oxicache-cli bench`, builds alternating, 6 s runs):

| | result |
|---|---|
| server user CPU per request, 4 KiB and 1 KiB shapes | lower in 38 of 41 pairs (4 KiB 16-key batches 2.23–2.91 → 1.48–2.42 µs; one hot key, single GETs 0.21–0.24 → 0.16) |
| syscalls per request (`strace -c`, 4 KiB batches) | the same: `writev` 0.5, `recvfrom` 0.25, `epoll_wait` 0.063 |
| requests/s | within the machine's spread on read-only shapes; higher at 30 % and 50 % writes |
| peak RSS, 1 KiB values, 30 % writes | 64–79 MiB against 64–68 over 13 pairs: 68.4 against 66.0 on average, higher in 8, equal in 3 |

The pin held through the `writev` delays reclaiming everything any thread retired
meanwhile, where a handle holds only the reply's own entries. Not adopted while it costs
memory on a write-heavy shape.

## Round 29: the engine against memcached's, in process (2026-12-09)

Round 27 compared the two servers over the network, where the kernel is four fifths of
the cost. This round takes the network out: `oxicache_core::Cache` is called directly from
bench threads, and so is memcached 1.6.46's engine. memcached was built from its release
tarball with its default `-O2`; its own `main()` runs in a background thread with only a
unix socket open, so settings, slabs, the LRU maintainer, the slab mover and the clock
start as in production. Bench threads call `item_get` + `item_remove` for a GET and
`item_alloc` + `store_item` + `item_remove` for a SET, as its text protocol does per
request, each thread with one worker's `LIBEVENT_THREAD` for stats. Its hash table is
fixed at 2^21 buckets (`hashpower=21,no_hashexpand`): expansion pauses only memcached's
own workers, so it would race the bench threads.

1M keys of 16 bytes, 128-byte values, keys drawn uniformly unless stated; "mix" is 90 %
GETs and 10 % SETs over a Zipf 0.99 curve. A 1 GiB budget except "evict", which writes all
1M keys into 64 MiB (`-m 64`). oxicache with 12 shards, as the server builds it. 3 s runs,
million operations per second, best of 3 rounds (2 at 16 and 32 threads); the rounds
differed by under 7 %. The machine has 12 hardware threads, so 16 and 32 oversubscribe it.

| | 1 thread | 4 threads | 12 threads | 16 threads | 32 threads |
|---|---|---|---|---|---|
| GET hit, entry cloned: oxicache | 6.20 | 18.0 | 29.7 | 29.7 | 29.1 |
| GET hit: memcached | 2.83 | 9.19 | 19.6 | 19.0 | 20.1 |
| GET hit, borrowed (`get_in`): oxicache | 6.92 | 23.7 | 34.3 | | |
| GET miss: oxicache | 7.21 | 27.9 | 49.8 | 49.8 | 48.8 |
| GET miss: memcached | 6.70 | 24.8 | 44.2 | 41.9 | 41.8 |
| SET over an existing key: oxicache | 2.36 | 5.60 | 8.81 | 8.69 | 7.92 |
| SET over an existing key: memcached | 1.39 | 1.67 | 1.72 | 1.76 | 1.68 |
| mix: oxicache | 10.0 | 30.4 | 52.9 | 51.9 | 48.6 |
| mix: memcached | 5.94 | 13.1 | 13.8 | 13.7 | 13.0 |
| evict: oxicache | 2.98 | 6.56 | 9.38 | 9.23 | 8.33 |
| evict: memcached | 1.12 | 1.22 | 0.99 | 0.95 | 0.88 |

A miss is one hash and one bucket probe in both, and they are level within 10–20 %. A hit
costs memcached an item-lock round trip twice (the lookup and the reference drop) and a
locked stats update, against one epoch pin and a refcount for oxicache. memcached's writes
stop scaling at four threads: every allocation and free takes the global `slabs_lock`, and
every link the LRU lock of its slab class, of which this load has one. Under eviction
its `item_alloc` gives up after its retries and returns nothing, which the server answers
with `SERVER_ERROR out of memory`: 0–3 times a run up to 4 threads, 299–1,069 at 12,
350–379 at 16 and 495–545 at 32. oxicache refused no write.

### Memory under eviction

The 64 MiB evict runs, 10 s at 1–12 threads, resident memory less the bench's own key
table and access rings:

| | 1 thread | 4 threads | 12 threads | 16 threads | 32 threads |
|---|---|---|---|---|---|
| oxicache: entries resident | 310,688 | 310,688 | 310,688 | | |
| oxicache: peak | ~66 MiB | ~66 MiB | 75–79 MiB | 70 MiB | 78 MiB |
| memcached: entries resident | 279,616 | 279,616 | 279,616 | | |
| memcached: end of run | ~80 MiB | ~81 MiB | ~80 MiB | 83 MiB | 84 MiB |

memcached's `-m` bounds its slab pages alone; 16 MiB of its figure is the fixed 2^21-bucket
table, which grown on demand would be about 4 MiB. oxicache's budget charges each entry its
slab chunk plus 24 bytes for its index and queue slots (192 + 24 bytes here, so 310,688
entries are exactly 64 MiB), and holds 11 % more entries in it.

What lies beyond the budget, from a counting copy of the slab (1 s samples, 12 threads):
56.9 MiB of live chunks; 61.3–61.4 MiB carved, the 4.3–4.4 MiB difference sitting on the
free lists; 0–1.3 MiB retired and not yet collected; about 10–12 MiB outside the slab
against the 7.1 MiB the slot charge allows. Two things, then:

- Outside the slab, about 3 MiB over the charge at any thread count. The likely part is the
  index: an eviction leaves a ghost for three quarters of a shard's length in evictions, so
  the index holds about 1.75 slots per live entry. The last huge page of the slab is
  resident whole. (Inferred from the remainder; the index was not measured on its own.)
- Free-list slack under many writers. A chunk is freed on whichever thread flushes the
  epoch, while other threads' magazines run dry and carve fresh chunks; the slab never
  unmaps, so the high-water mark of that churn stays resident. None at one thread, 4.4 MiB
  at 12, no more past the hardware threads. Flat over the run: not a leak.

Not changed: charging the index at its real size, or evicting against carved rather than
live slab bytes, would hold the budget exactly, at the cost of about 4 MiB of entries under
many concurrent writers.

## Round 30: an epoch collector of the cache's own (2026-12-09)

crossbeam-epoch is replaced by `oxicache_core::epoch`, about 450 lines with comments and without tests.
crossbeam's flush moves the thread's bag onto a global queue and collects up to eight bags
back off it. That cost 1,700 instructions each time, which is why retirements were batched
(round 27), and with several writers flushing at once the queue's head line moved between
cores on every flush.

The new collector keeps crossbeam's rule (the epoch moves from `e` to `e + 1` once every
pinned thread shows `e`; a bag sealed at `e` is freed at `e + 2`) but no global queue:

- Each thread has a 128-byte slot holding the epoch it pinned at. Slots are reused when
  threads exit and are never freed, so there is no limit on threads. Pinning is one
  `lock cmpxchg` on the thread's own slot, as in crossbeam.
- A retired value is kept inline in the bag (two words and a drop function, no box per
  retirement). The bags stay with the thread that filled them. A flush seals the open bag,
  scans the slots, tries one compare-and-swap on the epoch, and frees this thread's bags
  that are two epochs old.
- A thread with bags waiting also tries every 64th outermost unpin, so a worker that stops
  writing but keeps reading still frees them.
- Two things go on a mutex-guarded list that any flush drains: what an exiting thread
  could not free yet, and index tables replaced by a resize. Tables are large and retired
  rarely. Kept on the thread that grew them, they would stay until that thread wrote again:
  1M keys loaded by one thread held 15 MiB of old tables.

`oxicache_core::epoch` was a re-export of crossbeam-epoch. It is now this module, which
offers `pin()`, `Guard` and `Guard::flush`, the parts the server and `Cache::get_in`
use. Code that used other crossbeam-epoch items through it must take them from
crossbeam-epoch itself.

Measured on a 4-vCPU cloud container, shared, not the machine above. Builds alternating,
ranges over the rounds.

The collector alone: a thread retires 16 boxed `u64`s and flushes, 2M values per thread.

| ns per retired value (allocation, retire, a flush per 16) | crossbeam | own |
|---|---|---|
| 1 thread | 36.2–37.2 | 17.3–17.5 |
| 4 threads at once | 511–559 | 65–76 |
| a pin and unpin, 1 thread | 7.3–7.5 | 7.1 |

The engine, called directly from bench threads: 16-byte keys and 12 shards. `set` overwrites
1M keys of 128 B, `set4k` 100k keys of 4 KiB, `evict` writes 1M keys into 64 MiB,
`evict4k` 100k keys of 4 KiB into 64 MiB, `mix` is 90 % GETs over a Zipf 0.99 curve, and
`get` is a GET hit with a cloned entry. 3 s runs, three rounds, million operations per
second.

| | crossbeam | own |
|---|---|---|
| set, 1 thread | 1.74–1.95 | 1.73–1.81 |
| set, 4 threads | 4.38–4.55 | 4.83–5.18 |
| set4k, 4 threads | 3.21–3.43 | 3.29–3.47 |
| evict, 1 thread | 2.21–2.34 | 2.32–2.42 |
| evict, 4 threads | 3.61–3.80 | 3.96–4.58 |
| evict4k, 4 threads | 2.59–2.79 | 2.63–2.86 |
| mix, 4 threads | 18.0–19.3 | 18.4–19.7 |
| get, 1 thread (12 alternating runs, median) | 5.51 | 5.37 |
| get, 4 threads | 23.2–25.9 | 24.9–26.4 |

On one thread the flush was never a large share of a write. With four, overwrites and
evicting writes need 7–17 % less CPU each (`set` 857–885 → 750–807 ns, `evict`
1,010–1,054 → 841–959 ns). Peak memory is level: within 1 MiB in every case except
`evict4k`, whose peak moved 72–86 MiB on the old build alone.

Through the server: server and `oxicache-cli bench` on two CPUs each, so 2 shards and
2 workers. 8 connections × 16 in flight unless stated, 3 s of writes first to fill the
keys, then a 5-6 s measured run. The table gives server CPU (user + system) per request in
µs, and the number of pairs in which the new build used less.

| | crossbeam | own | lower in |
|---|---|---|---|
| 128 B, 16-key batches, 50 % writes | 5.36–6.24 | 4.05–5.30 | 3/3 |
| 128 B, 16-key batches, 30 % writes, 32 MiB (evicting) | 4.67–5.57 | 4.30–4.42 | 3/3 |
| 128 B, single keys, 30 % writes | 0.97–1.01 | 0.93–0.99 | 2/3 |
| 128 B, single keys, 64 × 1, 30 % writes (median) | 5.96 | 5.60 | 7/8 |
| 1 KiB, 16-key batches, 50 % writes (median) | 13.73 | 13.55 | 6/8 |
| 4 KiB, 16-key batches, 30 % writes (median) | 30.96 | 30.14 | 7/8 |
| 128 B, 16-key batches, reads only (median) | 1.64 | 1.60 | 5/8 |

Peak RSS matched in most runs, with single outliers on both sides (4 KiB: 454–460 against
454–468 MiB). One shape was higher across the board: 64 × 1 single keys, at 80–84 MiB
against 79–81 MiB over eight runs.

The flush thresholds of round 27 stay. Flushing large entries every 64 entries or
256 KiB, or every 16 or 64 KiB, did not move the throughput or peak memory of the 4 KiB
shapes beyond the spread between runs.

## Round 31: io_uring event loops instead of tokio (2026-12-15)

The server no longer uses tokio or tokio-rustls. Each worker thread (one per CPU) runs its
own event loop over its own io_uring, through the `io-uring` crate's raw bindings: no
general-purpose runtime on top. The protocols became sans-IO sessions (`Session` in
`worker/session.rs`, implemented by the framed protocol in `tcp.rs` and by HTTP/1.1 in
`h1.rs`) that turn input bytes into queued answers. The worker owns the sockets, the
listeners, the buffers, TLS and the deadlines. The client library, the CLI and its `bench`
stay on tokio. `oxicache-wire`'s async helpers moved behind a `tokio` feature, which the
client enables.

The goal was a server that uses less memory than the tokio one in every case measured,
with as many threads and at least its throughput. It runs the same threads: `main` (which
only waits for signals), the TTL crawler and one worker per CPU, 4 threads on two CPUs for
both builds, with or without the HTTP front end. Listeners are served on the workers, so
there is no accept thread.

### How a worker runs

- **Ring setup.** `SINGLE_ISSUER | DEFER_TASKRUN | COOP_TASKRUN | SUBMIT_ALL`, 256
  submission and 1,024 completion entries. Completion work (copying received data, posting
  completions) runs only when the worker waits, in one batch. Every submission made while
  handling a batch goes to the kernel in the same `io_uring_enter` that waits for the next
  batch, with the next deadline as its timeout. The queues are small on purpose: the
  kernel's pages for them count in the process's RSS whether they are used or not
  (1,024/8,192 entries cost 0.4 MiB idle for two workers).
- **Receive.** One multishot receive per connection, into a ring of provided buffers that
  each worker shares between its connections (128 × 32 KiB of address space). A connection
  waiting for input holds no buffer. The kernel takes buffers in ring order, so a ring
  holding all of them would cycle through every one and make them all resident. It holds 16
  at first, refilled before each wait from a LIFO stack of free buffers, so the same few
  warm buffers go round. The ring grows (doubling its target) only when a receive found it
  empty while at least half as many connections as its target had input waiting to be
  served, i.e. when many connections really are receiving at once, not because one
  connection's burst outran the refill. Once a second, buffers no receive has taken since
  the last check are given back to the kernel (`MADV_DONTNEED`) and the target halves
  again if nothing needed more.
- **Requests are served from the kernel's buffer.** Only a request that a buffer ends in
  the middle of is copied, into an input buffer of the connection's own, and only as many
  bytes as complete it (the session reports the request's length). That buffer is freed as
  soon as it is empty. Past 4 MiB it moves to an anonymous mapping of its own, grown with
  `mremap` and unmapped once the request is served: a heap buffer grown step by step to a
  32 MiB request left every step it outgrew resident in the worker's malloc arena (the
  allocator keeps freed memory, see `tune_allocator`), about 30 MiB per worker for good.
- **Large requests skip the ring.** A request with at least 64 KiB still to come is
  received with single-shot receives straight into the connection's input buffer (plain
  connections), growing it with what arrives, and so are the connection's next few
  receives, so a peer that sends large values keeps them out of the ring from their first
  byte. A SET or SETEX goes further: once its key has arrived, the cache hands out a
  `Vacant` entry (`Cache::vacant`, key in place, value not yet written), what has arrived
  of the value moves into it, the input buffer is freed, and the rest of the value is
  received straight into the entry; `Cache::insert` then stores it as `set_ex` would. Over
  TLS the value is copied there from the decrypted records. A value is so never held
  whole anywhere but in the entry that keeps it, and never copied. Anything the normal
  path would refuse (before AUTH, over the frame limit, malformed, too large for the cache)
  still takes the normal path, which answers it.
- **One send per drained burst.** A receive only marks its connection. Once the whole
  batch of completions has been handled, each marked connection is driven once: one `send`
  (or `sendmsg` over the answer queue's pieces) with everything that the batch's receives
  answered. One send is in flight per connection. Input that arrives during a send is kept,
  and served after the send completes, as the tokio server's flush-then-read did. Past
  256 KiB of kept input the receive is cancelled until the answers are out. The answer
  queue is allocated at the first answer and freed after each complete flush, so an idle
  connection holds no buffer.
- **Accepting on the workers.** Each listener is given to one worker (in turn), which
  polls it on its ring, accepts up to 64 connections per readiness and deals them out to
  all the workers round-robin through their mailboxes (an eventfd each ring reads); one
  for itself is adopted in place. Not multishot accept: under the connection limit a slot
  is taken before each `accept`, so that connections over the limit wait in the listen
  backlog. When no slot is free the listener joins a FIFO queue of waiting front ends and
  stops polling; a closing connection hands its slot straight to the first of them, whose
  worker is woken to accept with it. So front ends sharing one limit are served in the
  order they started waiting, and an idle listener holds no slot. `SO_REUSEPORT` per worker
  would split one budget across sockets that cannot see each other. Stopping a front end
  takes its listener off its worker (waiting for the poll's cancellation) before the
  socket is shut.
- **Timers.** Each connection keeps its deadline (AUTH, handshake, idle, write, linger). One
  binary heap per worker holds at most one live entry per connection: a deadline that moves
  later costs a store, an earlier one a push. Stale entries are skipped when they surface,
  and the heap is rebuilt once they outnumber the live ones.
- **TLS** is a rustls `ServerConnection` fed by hand. `read_tls` reads straight from the
  received buffer, and every complete record is decrypted and served before the answers
  are encrypted and sent in one send. Answers are encrypted at most 63 KiB at a time, the
  next part once the last is sent, into a 64 KiB ciphertext buffer taken from a per-worker
  pool (up to 256 KiB kept) and given back once sent: a TLS connection between sends holds
  no ciphertext buffer, and a peer that does not read holds one part. `close_notify` goes
  out before a lingering close.
- **Close and shutdown.** Closing a connection cancels everything it has in flight
  (`ASYNC_CANCEL` by fd, all). Its socket is closed and its slot under the limit given
  back only when the last of those completions is reaped, so no buffer or fd is reused
  under an operation. `Server::start` returns a `Running` handle. `shutdown()` stops
  accepting, tells the sessions (HTTP closes each connection once it has no request in
  progress; framed connections keep being served), waits up to the drain timeout, then
  aborts the rest. Dropping the handle aborts at once. `main` blocks SIGINT and SIGTERM
  before any thread starts and waits for them with `sigwait`.

Behaviour is unchanged, with two exceptions. A framed connection's answers per burst are
now capped at 1 MiB, as HTTP's already were (the rest of the burst is served after that
write). Its idle clock now restarts after a write completes, as round 22 made HTTP's do.

The server is Linux only (6.1 or later for `DEFER_TASKRUN`), and it needs io_uring at all.
Docker's default seccomp profile refuses io_uring, so under it the server stops at startup
with `setting up io_uring: ...`, and so does a kernel with `kernel.io_uring_disabled` set
(README).

Not tried: registered (direct) descriptors and a registered ring fd. They would save an fd
lookup per operation and per `io_uring_enter`, but sockets accepted on one worker would
have to be installed into another ring's table.

### Measurements

A 4-vCPU cloud VM (kernel 6.18), shared, not the machine above. Server on CPUs 0–1 (two
workers, two shards), clients on CPUs 2–3 (the tokio build's `oxicache-cli bench` for both
servers), `--capacity 256M`, `--max-conns 20000`. Each run starts a fresh server,
alternating tokio/io_uring. Both binaries sit in directories with paths of the same length
and are in the page cache first (fault-around maps a cached binary's text in larger
batches, which would show as RssFile). RSS is VmRSS at the measuring point, peak is VmHWM;
ranges are over three runs of each build unless stated.

| memory, MiB | tokio RSS | io_uring RSS | tokio peak | io_uring peak |
|---|---|---|---|---|
| idle, no connections | 3.8–4.1 | 3.5–3.6 | 3.8–4.1 | 3.5–3.6 |
| idle, with the HTTP front end | 3.9–4.1 | 3.6–3.7 | | |
| 10,000 idle authenticated connections | 139.7–139.8 | 9.9–10.0 | | |
| 10,000 idle TLS connections | 201.8 | 82.5 | | |
| 2,000 idle TLS connections | 44.3 | 20.2 | | |
| 16 peers GET 32 MiB and do not read | 37.0–37.4 | 35.8–36.0 | 68.6–69.2 | 35.8–36.0 |
| the same over TLS | 38.9–42.4 | 38.5 | 69.7–73.4 | 38.5 |
| 1 MiB values, 4 × 1, 50 % writes | 73.4–76.3 | 60.8–61.9 | 73.4–76.3 | 60.8–61.9 |
| the same over TLS | 70.2–77.2 | 58.9–61.9 | 70.2–77.2 | 58.9–61.9 |
| 32 MiB values, 2 × 1, 50 % writes | 141.0–144.0 | 100.2–132.2 | 204.7–216.2 | 162.9–170.5 |
| the same over TLS | 117.0–149.0 | 101.8–133.8 | 243.1–276.3 | 163.1–168.0 |
| churn: 8 × 16 connect, AUTH, GET, close | 6.9–7.0 | 6.3–6.4 | | |
| the same over TLS | 8.5–8.7 | 7.2–7.3 | | |
| the same over HTTP | 5.0–5.2 | 4.3–4.4 | | |
| HTTP front end under load (8 × 64) | 7.5–7.6 | 6.4–6.5 | | |
| 2,000 idle HTTP keep-alive connections | 34.2–34.4 | 5.4–5.5 | | |
| cache full at 64 MiB: total | 77.4–85.6 | 77.5–81.7 | | |
| the same, server's own share (10 runs) | 5.45–5.70 | 5.49–5.68 | | |
| cache full at 256 MiB: total | 268.7–272.8 | 268.7–272.6 | | |
| the same, server's own share (10 runs) | 6.58–6.81 | 6.61–6.77 | | |

The full-cache rows are measured after a 4 KiB, 90 % writes run that fills the cache. Their
total is the cache's slab (its `MADV_HUGEPAGE` regions), the same code in both builds, which
lands on 2 MiB steps with how much a run wrote; the "server's own share" is RSS less the
slab. That share is level: the io_uring build holds 0.2–0.4 MiB more anonymous memory (the
16 receive buffers per worker that the ring keeps queued, warm once used) and maps
0.3–0.4 MiB less of its smaller binary. The churn rows served about as many connections
per second on both builds (TLS: 1.9–2.2k on both, bound by handshakes; HTTP: 49–51k
against 15–47k).

| profile | req/s, tokio | req/s, io_uring | µs CPU/req, tokio | µs CPU/req, io_uring | peak, tokio | peak, io_uring |
|---|---|---|---|---|---|---|
| 8 × 1 | 131–136k (135k) | 137–144k (140k) | 7.43 | 6.87 | 15.5–17.6 | 16.7–17.4 |
| 64 × 1 | 204–209k (207k) | 206–219k (211k) | 6.68 | 6.24 | 24.9–25.6 | 19.8–19.9 |
| 8 × 16 pipelined | 662–786k (688k) | 654–743k (683k) | 1.01 | 0.93 | 24.4–26.4 | 23.6–25.7 |
| 64 × 2 | 319–334k (327k) | 333–353k (338k) | 3.65 | 3.39 | 27.3–27.7 | 21.9–24.0 |
| 1 KiB, 50 % writes, 8 × 16 | 457–602k (551k) | 453–629k (567k) | 1.43 | 1.41 | 118.4–118.7 | 118.1–118.3 |
| 4 KiB, 90 % writes, 12 × 32 | 376–553k (448k) | 368–535k (473k) | 2.16 | 2.04 | 266.8–270.8 | 268.5–270.7 |
| TLS, 8 × 16 | 618–695k (654k) | 653–700k (684k) | 1.06 | 0.98 | 25.2–27.3 | 24.4–26.6 |
| TLS, 64 × 1 | 184–191k (186k) | 185–193k (187k) | 7.65 | 7.08 | 26.4–26.6 | 21.0–21.1 |
| 1 MiB values, 4 × 1, 50 % writes | 4.30–4.81k | 5.08–5.15k | 328–354 | 213–218 | 70.3–76.4 | 59.7–62.8 |
| the same over TLS | 2.58–2.82k | 3.12–3.24k | 612–671 | 433–439 | 72.2–75.4 | 59.0–63.0 |

128 B values and 10 % writes unless stated, peak in MiB. Five runs of each build (1 KiB:
21, 4 KiB: 13; 1 MiB values: three), a 2 s warm-up and a 6 s measured run (1 MiB: 5 s, no
warm-up). Ranges over the runs, medians in parentheses, CPU per request (utime + stime
from `/proc/<pid>/stat`) in median.

- **Memory** is lower in every row where the server's own memory shows. Idle connections
  cost 0.7 KiB each instead of 13.9 KiB (8.1 instead of 20.2 KiB over TLS): no read
  buffer, no write buffer and no task per connection, only the session, the TLS state if
  any, and the kernel's socket. A peer that asks for a large value and does not read holds
  one ciphertext part over TLS and nothing of its own in plain text. Large values are
  received into their entry, so a 32 MiB SET in flight costs 32 MiB and not as much again
  in an input buffer: that is the slow-reader rows' peak (the SET that stored the value
  they ask for) and most of the 35–110 MiB lower peak with 32 MiB values. Where the cache
  dominates (8 × 1, 1 KiB, 4 KiB, a full cache), the total follows how many 2 MiB slab
  pages a run's writes touched; peak less slab is lower (8 × 1: 4.7–5.4 against 5.4–5.6
  MiB; 1 KiB: 6.1–6.3 against 6.4–6.7), level with 4 KiB values (6.5–6.7 against
  6.6–6.8) and with a full cache (above).
- **Server CPU per request** is lower in every profile, by 1–8 % in median for small
  values and by about a third for 1 MiB values, which are no longer copied on their way
  into the cache.
- **Throughput** is at the tokio build's level or higher in median in every profile but
  8 × 16 (−0.7 %, ranges overlapping); the medians add up to 3 % more. The generator is
  the limit, not the server: the bench client used most of its two CPUs in every run of
  both builds, the server well under its two, so req/s follows the client's own CPU per
  request, which moves 10–20 % between runs of the same build on this shared VM (1 KiB:
  13 runs gave the io_uring build a 9 % lower median, 8 more in the other order 12 %
  higher).

### Against memcached at the CPU ceiling (2026-12-17)

Back on the Ryzen above (kernel 6.18). Each server held to one core: oxicache on CPU 0
with one worker, memcached 1.6.47 (`docker.io/library/memcached`, rootless podman on the
host network, pinned with `taskset`) with `-t 1`. CPU 1, CPU 0's SMT sibling, left idle;
the load tool on CPUs 2–11. Each server's own max-load driver: `oxicache-cli bench
--batch 1` against oxicache, memtier_benchmark (binary protocol, 8 threads,
`--distinct-client-seed`) against memcached. 400k keys, prefilled by the same tool, so
every GET hits. 12 s runs, three rounds; medians, ranges in parentheses.

The server core was 100 % busy in every run. Loopback softirq on that core (13–37 %) is
not charged to the server's process, which shows 63–87 %: saturation and CPU per request
are taken from the core's busy time in `/proc/stat` (user, system, irq, softirq).

| profile | oxicache, req/s | memcached, req/s | | µs of the core per request, oxicache / memcached |
|---|---|---|---|---|
| 64 × 16, 256 B, GETs | 1.49M (1.45–1.50M) | 736k (734–745k) | +103 % | 0.67 / 1.36 |
| 64 × 16, 256 B, 30 % SETs | 1.45M (1.37–1.47M) | 787k (774–796k) | +84 % | 0.69 / 1.27 |
| 256 × 1, 256 B, GETs | 168k (161–168k) | 116k (115–117k) | +44 % | 5.97 / 8.59 |
| 256 × 1, 256 B, 30 % SETs | 160k (160–166k) | 116k (108–119k) | +38 % | 6.25 / 8.63 |
| 64 × 16, 1 KiB, GETs | 952k (937–965k) | 598k (592–605k) | +59 % | 1.05 / 1.67 |
| 64 × 16, 1 KiB, 30 % SETs | 908k (905–917k) | 633k (612–646k) | +43 % | 1.10 / 1.58 |

Resident memory at the end of a run: 136 against 157 MiB with 256 B values, 458 against
463 MiB with 1 KiB.

- The drivers differ, so the req/s are each server's capacity only because both cores
  were saturated. The protocols differ too: memcached's binary header is 24 bytes, a frame
  header 5.
- memtier without `--distinct-client-seed` gives every connection the same key sequence:
  64 connections then ask for the same key at about the same time, and 6M SETs over 4M
  keys touched only 96k of them. memcached measured 1.11–1.20M req/s at 64 × 16 with
  256 B values and 0.83–0.91M with 1 KiB that way, on keys that stayed in its CPU caches.
  `oxicache-cli bench` seeds each connection and pipeline slot apart.
- A first try gave each server two cores and the drivers eight threads. The processes
  used 151 % (oxicache) and 165 % (memcached), and the cores' busy time was not taken,
  so whether they were saturated is not known. With one core each, they were.
- Not measured: latency at saturation.

#### A full 256 MiB cache

The same pinning, `--capacity 256M` against `-m 256`. 4M keys of 256 B values, about
1.2 GB, so both caches stay full and evict. A 10 s fill of SETs only at 64 × 16, then
30 s at 64 × 16 with 30 % SETs over uniformly drawn keys; resident memory sampled every
second of the 30 s. Three rounds, the servers alternating. Entries held: memcached's
`curr_items`; for oxicache its GET hit ratio over uniform keys times the 4M keys (the
same estimate gives memcached 705k against its 698,880).

| | oxicache | memcached |
|---|---|---|
| resident after the fill | 258.6–258.7 MiB | 266.5 MiB |
| resident through the 30 s | 258.7–258.8 MiB | 266.5 MiB |
| peak | 258.7–258.8 MiB | 268.1–268.2 MiB |
| entries held | ~777k (19.4 % of the keys) | 698,880 (17.6 %) |
| req/s, 30 % SETs, evicting | 1.45M (1.44–1.54M) | 251k (251–252k) |

Both stay at their budget plus a few MiB, flat through the run and level across rounds.
oxicache holds 11 % more entries in 8–10 MiB less, as in round 29's in-process
comparison. memcached's throughput drops from 787k with every key present to 251k here,
with 82 % of its GETs missing and every SET evicting; why was not profiled. Its LRU
maintainer and other background threads are pinned to the same core as its worker.

### Found in review and fixed

Found with focused tests and a stress client (random pipelined framed traffic plain and
over TLS, with random write splits, aborts and resets, large values, slow readers of 4 MiB
answers, pipelined HTTP with chunked bodies, shutdown under load, up to 2,000 clients at
once; every answer checked):

- After a peer's `close_notify`, rustls's `read_tls` takes nothing and returns 0. Bytes
  after it in the same receive kept the worker looping forever. They are now dropped.
- Answers queued in the same batch as a record that failed to decrypt met a rustls
  connection that refuses plaintext. The send path unwrapped that error and the worker
  panicked: with `panic = "abort"`, any peer could take the server down before
  authenticating. The answers are now dropped and only the alert goes out.
- The timer heap rebuild left out the connection being handled (it is out of its slot
  then), so that connection lost its deadline for good. The heap is now rebuilt before the
  push.
- A lingering close waited for its read timeout (1 s) after the peer closed, holding the
  slot. The tokio server closed at EOF, and so does this one now.
- The TLS ciphertext buffer kept the capacity of the largest answer for the connection's
  life (40 idle TLS connections that had each read a 4 MiB value held 191 MiB), and all
  queued answers were encrypted at once, so each large answer to a TLS peer became a
  private copy of the whole value until it was read (16 such peers: 665 MiB). Both are
  gone with the pooled 63 KiB parts above.
- Refilling the provided-buffer ring wrote each entry through a `&mut` to it, the first
  entry included, whose spare field is the ring's tail that the kernel reads at any time.
  Entries are now written field by field through raw pointers, and the tail only with an
  atomic release store.

One more is in the kernel (6.18). About one stress run in twelve ended with a connection
open until the idle timeout. An ftrace of the io_uring events showed why: a multishot
receive misses a peer's reset that arrives while data is still queued. The round that
reads that data has already spent the reset's wakeup; when its last receive leaves the
socket empty, the receive waits for another wakeup, which never comes (only a FIN, not a
reset, makes the kernel try once more). Each socket now also has a one-shot poll for
`POLLERR | POLLHUP`, which does not depend on the receive's state. When it reports a reset,
the receive is cancelled and armed again (and again whenever it reports an empty socket
after that), so the new one reads what is left and then the error. This costs one more
submission per connection and one more completion at its close. A focused client that
left 2–10 connections stuck in every 5 s run leaves none, and a unit test with 512 B
buffers reproduces the miss every time without the poll.

(Later: on a Unix socket a FIN is missed in the same way, about once in 10,000 to 100,000
half-closes. The poll reports `POLLRDHUP` too, and the receive is started over unless it
has reported the end by then.)

## Round 32: production traces, and the memtier comparison checked (2026-12-17)

A 4-vCPU cloud VM (Xeon, 260 MiB L3, kernel 6.18), shared, not the Ryzen above. The servers
are memcached 1.6.24 (Ubuntu's package, native) and `oxicache-server` built at the head of the
pipelined-prefetch branch (ValiuchenkoVladyslav/oxicache#29). That branch changes no eviction
decision, but it does lower the CPU per request below.

### Twitter's production traces

Until now every hit ratio here came from the synthetic traces of `bench/hitratio`.
`bench/hitratio/twitter.sh` replays Twitter's production traces instead
([twitter/cache-trace](https://github.com/twitter/cache-trace), OSDI '20), with their key and
value sizes. The trace repository recommends clusters 52, 24 and 29 for miss-ratio work; 44
has tiny objects; 45 has many keys read once. Each trace here is the first 20M requests of its
cluster: 4M of warm-up, then 16M measured. The replay is look-aside: a GET that misses is
filled with the recorded value size. Both servers get the same memory limit (`--capacity`,
`-m`). The exact LRU charges key + value bytes only, with no metadata, so it gets more out of
the same budget than either server. Method and simplifications (TTLs ignored, `add`/`cas`
taken as SETs) are in `bench/hitratio/README.md`.

| cluster | prefix footprint | best possible (infinite cache) |
|---|---|---|
| 52 | 596 MiB, 2.59M keys, 242 B per object | 0.144 |
| 24 | 469 MiB, 0.65M keys, 758 B | 0.035 |
| 29 | 1,416 MiB, 2.38M keys, 624 B | 0.250 |
| 44 | 76 MiB, 1.70M keys, 47 B | 0.091 |
| 45 | 698 MiB, 5.60M keys, 131 B | 0.524 |

Miss ratio, then byte miss ratio, over the measured GETs. Items held at the end are
oxicache / memcached:

| cluster | cache | oxicache | memcached | exact LRU | items held |
|---|---|---|---|---|---|
| 44 | 8 MiB | **0.211** / 0.204 | 0.220 / 0.213 | 0.170 / 0.161 | 70.3k / 72.1k |
| 44 | 32 MiB | **0.126** / 0.116 | 0.134 / 0.124 | 0.094 / 0.083 | 281k / 286k |
| 52 | 16 MiB | **0.294** / 0.237 | 0.365 / 0.272 | 0.297 / 0.245 | 53.6k / 52.5k |
| 52 | 64 MiB | **0.211** / 0.166 | 0.226 / 0.182 | 0.204 / 0.162 | 221k / 215k |
| 52 | 256 MiB | **0.151** / 0.117 | 0.154 / 0.121 | 0.146 / 0.112 | 907k / 860k |
| 24 | 16 MiB | **0.147** / 0.151 | 0.263 / 0.279 | 0.164 / 0.168 | 21.9k / 33.7k |
| 24 | 64 MiB | **0.070** / 0.070 | 0.098 / 0.102 | 0.077 / 0.077 | 86.0k / 80.1k |
| 29 | 32 MiB | **0.442** / 0.302 | 0.483 / 0.363 | 0.465 / 0.338 | 45.4k / 36.4k |
| 29 | 128 MiB | **0.332** / 0.137 | 0.374 / 0.182 | 0.363 / 0.182 | 181k / 166k |
| 45 | 16 MiB | **0.586** / 0.349 | 0.622 / 0.402 | 0.597 / 0.365 | 83.5k / 61.3k |

- **oxicache misses less than memcached in all ten runs.** It misses less than the
  metadata-free exact LRU in six of them.
- **The widest gap is on mixed value sizes:** cluster 24 at 16 MiB, 0.147 against 0.263. There
  memcached held more items (33.7k against 21.9k) and still missed more. That fits its LRU
  evicting within each slab class, not across them; this was not confirmed further.
- **Where the LRU is ahead is per-item memory.** On cluster 44 (47 B objects), the LRU misses
  0.170 against our 0.211 at 8 MiB, because an entry costs us 56 B beyond the object (32 B
  header, 24 B of index and queue slots), more than its own size. memcached pays the same kind
  of cost and holds about as many items. Memory per record for tiny values is what this trace
  points at.
- **The replay over TCP is faithful.** The engine in-process (`lib`) gives the server's miss
  ratio to 3–4 decimals in every run. The one difference above 0.001 was cluster 52 at
  256 MiB: 0.1520 in-process against 0.1512 over TCP. Each process draws its own hash secrets,
  so two runs never split the keys the same way.
- **Not run:** cluster 45 at 64 MiB. Replaying cluster 45 over TCP takes about 15 minutes per
  size: its `add`s break the replay's batches up.

### The memtier comparison checked

Round 31's comparison drove each server with its own load tool: `oxicache-cli bench` and
memtier_benchmark. Four things were checked here: that both sides time the same thing, that
both servers are saturated, whether either driver is better at packing requests into packets,
and whether memcached was given its best settings. `bench/memtier/compare.sh` is the
comparison as a script.

- One server CPU (CPU 0, one worker or `-t 1`); the load on the other three.
- 400k keys, 256 B values, prefilled, so every GET hits.
- 8 s runs, three rounds alternating the servers; medians, ranges in parentheses.
- memtier at the head of its repository (`609d7a1`), binary protocol, `--distinct-client-seed`.

| shape | oxicache | memcached | µs of the server CPU per request, oxicache / memcached |
|---|---|---|---|
| 64 × 16, GETs | 1.85M req/s (1.54–2.08M), CPU 82–91 % busy | 527k (465–547k) | 0.49 (0.42–0.53) / 1.89 (1.83–2.15) |
| 256 × 1, GETs | 268k (214–284k) | 160k (153–162k) | 3.74 (3.52–4.65) / 6.24 (6.16–6.51) |
| 64 × 16, 30 % SETs | 1.09M (1.00–1.13M), CPU 63–74 % busy | 553k (480–610k) | 0.63 (0.61–0.65) / 1.81 (1.64–2.08) |
| 256 × 1, 30 % SETs | 237k (198–239k) | 154k (154–175k) | 4.21 (4.16–5.05) / 6.48 (5.72–6.49) |

- **Both sides time the same thing.** It is the server CPU's busy time in `/proc/stat` (user,
  system, irq, softirq) per completed request. Keys (~14 B), values, the uniform key pattern
  with a seed per connection, and the hit ratio match.
- **memcached was saturated in every run.** So was oxicache unpipelined. At 64 × 16 oxicache's
  CPU was 63–91 % busy: on three load CPUs, `oxicache-cli bench` cannot keep up with it any
  more, so its req/s there is a floor and only its CPU per request compares.
- **Packing does not favour oxicache.** How a driver packs requests into packets moves the
  server's kernel cost a lot (round 11: −41 % from client packing alone). memtier packs
  memcached's tighter, 0.125 TCP segments per request against our client's 0.158–0.162 at
  64 × 16. Unpipelined, both send exactly 2.00 segments per request.
- **Huge pages hardly matter.** The slab advises `MADV_HUGEPAGE`; memcached can only take huge
  pages with transparent huge pages set to `always`. With `always` and `-L`, memcached measured
  506–527k req/s at 64 × 16 GETs (1.88–1.95 µs), inside the range of the table's runs.
- **memtier's meta protocol is no reference.** It ends every request with an `mn` no-op, so
  memcached flushes per request: 1.65 segments and 5.3 µs per request at 64 × 16. A client of
  the meta protocol pipelines with quiet flags and one `mn` per batch. memcached's binary
  protocol is the best memtier offers it; how memcached does on a well-used meta protocol
  (mc-crusher, for example) is not measured.
- **The figures swing between sessions.** The table's oxicache rows are lower in CPU per
  request than an earlier run of the same binary in this session gave (64 × 16 GETs 0.60–0.70 µs,
  256 × 1 4.80–5.25 µs). memcached's moved less (1.95–2.34 and 6.23–6.48 µs). Across both
  sets, oxicache takes 3–4× less of the CPU per request at 64 × 16 and 20–40 % less
  unpipelined.
- **Not measured:** latency at saturation.

## Round 33: three SIMD candidates (2026-12-17)

Three places where wider compares might pay, each measured against what it replaces and kept
only if nothing got slower. This box is a 4-vCPU VM with no hardware counters and ±25 %
run-to-run noise across processes. So the engine runs were A/B in one process: the base
engine, copied under another crate name, and the candidate take turns in 200k-op trials
pinned to one CPU, and the result is the median and minimum over 40–60 trials. Scenarios that
do not reach the change agreed within 3 %.

| candidate | result | verdict |
|---|---|---|
| `Index::claim` finds an empty slot with `Bucket::matches(0)` (SSE2) instead of a loop that stops at the first empty word | alone, on L1-resident buckets: −62 to −74 % with empties at random slots, +175 % when slot 0 is empty. In the engine: inserting into a growing index +8 to +12 % (minimum over trials, three runs), evicting inserts +2 %, nothing faster | reverted. `claim` always takes the *first* empty slot, so buckets fill left to right and the old loop's early exit is well predicted, while `matches` loads all eight words every time. A branchless oldest-ghost pick made full buckets cost 9 ns flat (−66 % on mixed buckets, +64 to +178 % on uniform ones), so it was not tried in the engine |
| `-C target-cpu=x86-64-v3` | LLVM VEX-encodes the same SSE2 sequences (`vpcmpeqd`, not the 4-wide `vpcmpeqq`) and adds BMI2 shifts and ~110 `vzeroupper`s. Engine, 6 alternating processes per build: hit, miss, overwrite, evict and fill all within −3 to +2 % (medians). A repeat of hit and miss (10 each) gave +2.3 % and +1.5 % | not adopted: no gain, and the image would stop running on pre-Haswell CPUs. A real win would need a 4-wide `matches`, but loading the eight slot words one by one (relaxed atomics) is most of its cost, and that does not shrink |
| chunked bodies: `has_ctl` as a fold without early exit (vectorised) | 40 B line 35 → 3.5 ns, 1 KiB 683 → 43 ns, 4 B equal. `decode_chunked` per body: 16–64 B chunks −7 to −12 %, 1 KiB chunks with extensions −41 to −48 %, 300 trailer lines −51 to −56 % (also when rescanned on each 1 KiB read). 16 KiB chunks −2 to +5 %, inside the +7 % an identical copy of the old code swung by | **kept** |
| chunked bodies: `find_crlf` with `memchr` (new dependency) | 57 B line −82 %, 1 KiB with no CRLF −97 %, but a 4 B size line 2.4 → 4.2 ns: `decode_chunked` on 16–64 B chunks +10 to +18 % | reverted: the typical size line is the short one |

## Round 34: locked adds, per-call allocations, and the client (2026-12-17)

The same kind of 4-vCPU cloud VM (Xeon, kernel 6.18), shared. Server on CPUs 0–1 (two workers,
two shards), load on CPUs 2–3. The engine is measured in process from bench threads: 1M keys
of 16 bytes and 128-byte values in 1 GiB, 12 shards as the server builds them (`evict` writes
the 1M keys into 64 MiB, `mix` is 90 % GETs over a Zipf 0.99 curve, `hotin` is borrowed hits
over 1,000 keys, `del` a DEL and a SET of the same key). 2 s runs, three rounds alternating
the builds, medians with ranges.

### A locked add is a barrier

Every GET added to a hit or miss counter on its thread's line with `fetch_add`. On x86 that
is a `lock add`, a full barrier: no later load starts until it retires, so the CPU could not
start the next lookup's bucket and entry misses while this one finished. With a plain load
and store in its place, a lookup that misses to memory took 17 % less time in a first
measurement; the lock, not the line, was the cost.

A load and a store is only exact on a line no other thread writes. The counters now pick
their line by the caller's epoch participant: the slot the epoch collector gives each thread,
which no other live thread holds, reused when a thread exits (with release and acquire, so the
next holder sees the last one's counts). Slots now carry their number, and the numbers stay
dense. A cache keeps a line for each of its first participants, twice the CPUs or the shards
(whichever is more, rounded up to a power of two); participants past them share the old
striped lines with atomic adds. The epoch pin itself stays a `lock
cmpxchg`: it is the store-load fence the collector needs, and the server pins once per batch
of completions.

The writer's own counts got the same treatment: the index's entry and ghost counts and the
shard's eviction and expiry stats only change under the shard mutex, where a locked add was a
barrier inside the critical section.

### Single-key writes

`set_ex` and `del` went through `set_many` and `del_many`, which allocate a `Vec` of their
keys: a `malloc` and a `free` per write. They have paths of their own now. `set_ex` also
builds the entry (a slab chunk, the value copied in) after issuing the bucket prefetch and
before the insert, so the bucket miss and the chunk's miss overlap instead of following each
other. `set_many` builds each entry in its prefetch pass for the same reason.

| ns per op | threads | before | after | |
|---|---|---|---|---|
| GET miss | 1 | 22.1 (21.6–22.3) | 18.4 (18.0–18.5) | −17 % |
| GET miss | 4 | 22.1 (21.6–22.3) | 18.5 (17.5–18.5) | −16 % |
| GET hit, borrowed | 1 | 189 (187–201) | 173 (169–177) | −8 % |
| GET hit, borrowed | 4 | 147 (146–152) | 136 (134–150) | −8 % |
| GET hit, borrowed, 1,000 hot keys | 1 | 30.1 (29.2–31.2) | 27.7 (27.4–28.3) | −8 % |
| GET hit, borrowed, 1,000 hot keys | 4 | 31.1 (30.7–31.2) | 27.3 (27.1–28.3) | −12 % |
| GET hit, entry cloned | 1 | 231 (229–238) | 224 (216–228) | −3 % |
| GET hit, entry cloned | 4 | 188 (178–191) | 178 (176–186) | −6 % |
| SET over an existing key | 1 | 640 (613–679) | 540 (510–542) | −16 % |
| SET over an existing key | 4 | 928 (927–933) | 875 (864–883) | −6 % |
| evict | 1 | 471 (468–481) | 458 (454–460) | −3 % |
| evict | 4 | 1,055 (1,041–1,068) | 978 (975–979) | −7 % |
| mix | 1 | 174 (171–174) | 170 (169–176) | −2 % |
| mix | 4 | 237 (237–241) | 238 (237–239) | level |
| 16-key batch of GETs, per key | 1 | 59.4 (58.7–60.0) | 59.6 (58.4–60.1) | level |
| 16-key batch of SETs, per key | 1 | 297 (295–306) | 279 (279–289) | −6 % |
| DEL then SET | 1 | 809 (807–822) | 770 (768–779) | −5 % |
| DEL then SET | 4 | 1,598 (1,575–1,601) | 1,600 (1,596–1,614) | level |

Batches already counted once per batch and pinned once, so they hardly move. A cloned entry
still takes two locked refcount operations, which is why `get` moves less than `get_in`.

### Answer buffers pooled per worker

A connection's answer buffer (16 KiB) was allocated by its first answer and freed after
every complete send, so an idle connection holds none (round 31). That is a `malloc` and a
`free` per send; libc was 4.3 % of server CPU at 8 × 16. Workers now keep the buffers given
back, up to 256 KiB each, and lend one to a connection before serving it; a connection still
gives its buffer back once its answers are out. glibc kept the freed buffers anyway
(`tune_allocator`), so this costs no resident memory: peaks below are level. libc fell to
2.5 % of server CPU.

### The server, both changes together

Server CPU per request (user + system, `/proc/<pid>/stat`), µs; both builds driven by this
round's `oxicache-cli bench` and built with `cargo build --release -p oxicache-server`, as the
`Dockerfile` does. 5 s runs after a 2 s warm-up, three rounds alternating; medians, ranges in
parentheses.

| shape | before | after | | user, before / after | lower in |
|---|---|---|---|---|---|
| 8 × 16, 10 % writes | 0.669 (0.661–0.679) | 0.651 (0.648–0.660) | −2.7 % | 0.210 / 0.201 | 3/3 |
| 8 × 16, 50 % writes | 0.814 (0.810–0.822) | 0.769 (0.768–0.769) | −5.5 % | 0.358 / 0.289 | 3/3 |
| 64 × 1, 10 % writes | 6.01 (5.88–6.06) | 5.93 (5.82–6.01) | −1.3 % | 0.822 / 0.776 | 3/3 |
| 8 × 16, 16-key batches | 2.315 (2.281–2.343) | 2.221 (2.161–2.263) | −4.1 % | 1.525 / 1.389 | 3/3 |
| 16 × 16, 4M keys in 2 GiB | 0.688 (0.666–0.689) | 0.668 (0.658–0.678) | −2.9 % | 0.255 / 0.254 | 3/3 |

Peak RSS was level: 25.5–25.7 MiB at 8 × 16 on both, 20.2–20.6 MiB at 64 × 1. With 4M keys it
was 816–820 MiB against 810–814, but that cache never evicts: what it holds is what the 8 s
warm-up wrote, and the faster build wrote more of it (GET hit ratio 88.3–88.6 % against
87.6–88.1 %).

The kernel is most of every row, so the engine's gains show mostly in user time. Pipelined
GETs gain least: `prefetch_ahead` (round 32) already overlaps their misses, the locked add
included.

### The client

`oxicache-cli bench` used 2.3–2.9 µs of client CPU per request against the server's 0.65–0.8:
in every server table above, it is the client that runs out of CPU first. Per call it made a
`Bytes` copy of the key, cloned the body to keep a copy for a retry (the first clone of a
`Vec`-backed `Bytes` allocates its shared header), allocated a oneshot, and for a SET
serialised the value into a body that started at the key's size and was reallocated as the
value grew. Now:

- Bodies up to 46 bytes (keys of GETs, DELs, PINGs) ride inline in the request: the writer's
  queue holds 64-byte requests, and a GET allocates nothing to send but its oneshot.
- Only reads (GET, PING), which may be re-issued after being written, keep a copy of their
  body, inline. A request the writer never wrote comes back to its caller with its body: from
  the channel's send error, or from the writer, which hands back what it still holds when it
  stops. So an unsent write is still re-issued once, without a copy kept for it.
- A SET serialises into a buffer the thread reuses and is copied out at its exact size.
- The bench tallies its counts per task (three counters every task shared were lines both
  bench threads wrote on every request) and stops on a flag rather than reading the clock
  per request.

Client CPU per request (`/usr/bin/time`), µs, against this round's server; three rounds
alternating:

| shape | before | after | | req/s, before → after |
|---|---|---|---|---|
| 8 × 16, 10 % writes | 2.310 (2.261–2.315) | 1.993 (1.944–2.012) | −14 % | 853k → 988k |
| 8 × 16, 50 % writes | 2.949 (2.832–2.988) | 2.054 (1.999–2.078) | −30 % | 602k → 958k |
| 8 × 16, 16-key batches | 4.39–4.64 (4 runs) | 3.75–3.89 (3 runs) | −15 % | 417–442k → 493–508k |

The batch row gathers the alternating runs made before the VM was restored from a snapshot
partway through this table. After the restore the same binaries measured about 7 µs per
batch, so the rerun was dropped. Unpipelined (64 × 1) was not measured.

### Tried and dropped

- **Looking up the replaced entry before taking the shard mutex**, then prefetching its queue
  slot as soon as the mutex is held, so that the overwrite's two misses would leave the
  critical section: +10 % per SET at one thread, level at four. The lookup's entry miss then
  had nothing to overlap with. Four threads' SETs lose 18 % of their time to the mutex
  (`futex`, `sched_yield`), but it is the shard's lines changing hands, not those misses.
- **Prefetching the entry before the mutex** in the single-key SET: within noise.
- **Prefetching only the header line for a pipelined SET's key**, since a SET never reads the
  old value: 8 % more server CPU per request at 100 % writes. Chunks are 32-byte aligned, so an
  entry that starts mid-line has its key on the second line, which the key compare needs.
- **Storing a fresh entry's refcount instead of cloning it** for the index's handle (it is
  unpublished, so a plain store of 2 would do): nothing measurable.
- **Handing response bodies out of the client's read buffer** instead of copying each, to
  spare the reader thread's `malloc` and the caller thread's `free`: level.

### A measuring trap

A first run of the server table showed this round's build 5–8 % *worse*. Its binary was the
`target/release/oxicache-server` that `cargo test --release` had last rebuilt: building the
tests unifies the server's dev-dependency features into the binary, `oxicache-core/test-util`
among them, whose clock offset costs an atomic load per clock read. The binary built with
`-p oxicache-server` was byte-identical to the commit it came from, and that one measured
lower than the old build in every pair. Benchmark binaries are built with
`cargo build --release -p <crate>`.

## Round 35: Meta's and Wikimedia's production traces (2026-12-18)

Round 32 measured hit ratio on one company's production traces. `bench/hitratio` now replays
two more: Meta's memcache and KV cache traces (CacheLib's public release, 2022-2024), with real
key sizes, value sizes and operations, and Wikimedia's 2019 CDN traces, with large objects
and only reads. The replay is the same look-aside one (`src/trace.rs`); each trace's format
is read by `src/format.rs`. How each is mapped, with its caveats, is in
`bench/hitratio/README.md`.

A 4-vCPU cloud VM, memcached 1.6.24 with `-t 4`, oxicache with 4 shards. Each trace is its
first 2M lines: 400k of warm-up, then 1.6M measured. That is a smoke-test length, not
round 32's 20M, so these rows show that the benches work and what they point at, not final
numbers.

| trace | prefix footprint | best possible (infinite cache) |
|---|---|---|
| Meta `mc-1` (memcache, 2024-08-01) | 573 MiB, 384k keys, 1.6 KB per object; 3.5M requests | 0.096 (production saw 0.188) |
| Wikimedia `text-0` (pages) | 21 GiB, 877k objects, 26 KB | 0.439 |

Miss ratio, then byte miss ratio, over the measured GETs:

| trace | cache | oxicache | memcached | exact LRU | items held, oxicache / memcached | RSS MiB, oxicache / memcached |
|---|---|---|---|---|---|---|
| `mc-1` | 16 MiB | 0.223 / 0.192 | (0.140 / 0.164) | 0.228 / 0.195 | 9.6k / 48.5k | 43 / 44 |
| `mc-1` | 64 MiB | 0.143 / 0.093 | **0.131** / 0.113 | 0.142 / 0.091 | 38.9k / 56.2k | 101 / 69 |
| `mc-1` | 256 MiB | **0.096** / 0.031 | 0.099 / 0.035 | 0.094 / 0.029 | 185k / 139k | 300 / 263 |
| `text-0` | 256 MiB | **0.843** / 0.775 | 0.874 / 0.835 | 0.882 / 0.846 | 6.3k / 6.9k | 349 / 269 |
| `text-0` | 1 GiB | **0.722** / 0.606 | 0.773 / 0.692 | 0.772 / 0.696 | 26.1k / 29.3k | 1229 / 1039 |

- **memcached's 16 MiB row is not a like-for-like comparison.** memcached gives every slab class
  it uses at least one 1 MiB page, whatever `-m` says. Meta's value sizes touch 39 classes,
  so at `-m 16` it had 39 MiB allocated and 34.8 MB of items (`stats`: `total_malloced`,
  `bytes`). Meta runs need sizes well above 40 MiB.
- **At 64 MiB oxicache loses to memcached on requests**: it misses 0.143 of them against
  memcached's 0.131, 9 % more misses. It wins on bytes (0.093 against 0.113). memcached holds
  56k items to our 39k. The next section explains why; it is not fixed.

- **On the CDN trace oxicache misses least, by 3-5 points**, and is also ahead of the exact
  LRU, as on most Twitter clusters. Objects there average 26 KB, so per-item overhead does not
  matter. With values this large both servers' RSS runs above the limit: oxicache's by 20-36 %,
  memcached's by 1-5 %.
- **The replay over TCP is faithful here too:** the engine in-process gives the server's miss
  ratio to within 0.0006 on every row.
- **Replays are slow over TCP on Meta's traces:** 190 s for oxicache and 100 s for memcached per
  size, for 3.5M requests. Rows that stand for several requests of one key (`op_count`) cut
  the replay's batches short, and oxicache's fills wait for an answer where memcached's are
  `noreply`. The in-process lines take 2 s.

### Why memcached holds 56k items to our 39k on Meta's trace

It is not memory overhead. At the end of the 64 MiB run, every key the trace touched was
probed in both caches (a GET of each, after the replay):

- oxicache held 39.2k items with 61.8 MB of key and value bytes;
- memcached held 55.9k items with 53.2 MB.

oxicache keeps *more* payload in the same budget; its items are larger: 1,576 B on average
against 952 B. Its `used_bytes` (66.9 MB, charged per entry as slab chunk + 24 B of index and
queue slots) and memcached's `bytes` (56.5 MB, items with their headers, in 64 MiB of slab
pages) say the same. The resident items by size, with each size range's share of the measured
GETs:

| key + value | share of GETs | oxicache: items, MiB | memcached: items, MiB |
|---|---|---|---|
| under 128 B | 49.5 % | 22.5k, 1.7 | 33.2k, 2.1 |
| 128 B - 1 KiB | 33.1 % | 12.9k, 3.9 | 18.4k, 5.8 |
| 1 - 8 KiB | 9.4 % | 2.6k, 7.1 | 3.3k, 7.9 |
| 8 - 128 KiB | 3.2 % | 1.1k, 27.3 | 0.9k, 21.3 |
| over 128 KiB | 0.1 % | 80, 18.9 | 52, 13.7 |

Objects over 8 KiB get 3.3 % of the GETs and three quarters of oxicache's memory (46 MiB);
memcached gives them 35 MiB and holds some 16k more items under 1 KiB instead, which is where
the requests are.

- **oxicache behaves like an exact LRU here.** Both are size-oblivious: a 200 KB object is kept
  or evicted on recency and frequency alone, though it costs as much room as 1,500 small ones.
  The metadata-free byte LRU misses 0.142, oxicache 0.143. memcached beats both on requests.
- **memcached's size bias comes from its slab classes.** Each size class owns its own pages
  (`stats slabs`): 20 of its 1 MiB pages for the 19 classes up to 5.7 KB, and 44 for the 20
  classes above. Each class evicts only within itself, and the slab rebalancer
  moved 32 pages in the run. Large items cannot take memory from small ones beyond the pages
  their classes already have.
- **This is a loss on requests, and it stays.** At 64 MiB oxicache misses 0.143 of the GETs to
  memcached's 0.131. Where a miss costs one backend query whatever the value's size, as in a
  look-aside KV cache, that is 9 % more load on the backend at this size. In exchange it
  misses fewer bytes (0.093 against 0.113); at 256 MiB it is ahead on both (0.096 / 0.031
  against 0.099 / 0.035).
- **A size-aware second chance was tried and dropped.** In CAR's replacement, a tail that has
  been hit moves on instead of being evicted. The change let one larger than the shard's
  mean entry move on only with odds of the mean over its cost, so that what keeps an entry is
  its hits per byte. Engine in-process, Meta `mc-1` (miss ratio / byte miss ratio):

  | policy | 64 MiB | 256 MiB |
  |---|---|---|
  | CAR as it is | 0.143 / 0.094 | **0.096 / 0.031** |
  | odds mean / cost | 0.133 / 0.115 | 0.091 / 0.041 |
  | odds (mean / cost)^0.5 | 0.132 / 0.113 | 0.092 / 0.042 |
  | odds mean / cost, only above 8x the mean | 0.133 / 0.112 | 0.091 / 0.041 |
  | memcached (over TCP) | 0.131 / 0.113 | 0.099 / 0.035 |

  Every variant moves along the same line, requests for bytes: none beats memcached on both
  at 64 MiB, and at 256 MiB each gives up the byte lead to gain on requests. A fix would have
  to take memcached's request hits without its byte misses, and this does not. The code is
  not kept.
- **The server's 37 MiB of RSS above its budget is a separate matter.** The engine in-process
  peaks at 92 MiB for a 64 MiB budget (4 MiB of it the replay itself). A run whose replay
  never stores values over 64 KiB, which bypass the slab for glibc's allocator, peaks at
  84 MiB (a memory measurement only; that run's hit ratios are not a comparison). The other ~16 MiB is slab memory, which is never returned
  and is not moved between size classes when the mix of sizes shifts. The server adds about
  9 MiB of its own. Not looked into further.
- **A caveat on memcached's side:** the replay compresses ~40 minutes of trace into about two,
  and memcached's LRU works in wall-clock seconds (it re-bumps an item at most once a minute,
  and its classes' ages here were all 121-148 s). Its recency order is coarser in a replay than
  in production. The size bias above does not depend on that.


## Round 36: the allocator trimmed once a second, finer size classes (2026-12-18)

Two changes, both about memory:

- **glibc's free pages are given back once a second.** `tune_allocator` keeps what bursts free
  (trim threshold 256 MiB, mmap threshold 32 MiB) so that the next burst does not fault it back
  in, but then nothing was ever given back: 64 connections sending 16-key batches of 16 KiB
  values left 33 MiB free in glibc's heap for good, and values beyond the slab (over 64 KiB),
  freed in eviction order, left holes larger ones did not fit. A worker's one-second tick now
  calls `oxicache_wire::io::trim_allocator`, a `malloc_trim(0)` at most once a second for the
  process, which hands back the whole pages of every free chunk in every arena.
- **16 slab classes per doubling from 1 KiB to 64 KiB instead of 8**, so at most 1/16 of a chunk
  is padding, not 1/8: a 1 KiB value's entry takes a 1088-byte chunk instead of 1152, a 16 KiB
  value's 17,408 bytes instead of 18,432. 128 classes in all.

Measured on the Ryzen of round 31 (kernel 6.18), the server in a container: the image built
from the `Dockerfile`, rootless podman on the host network. Rootless podman here cannot set a
cpuset, and the server sizes its workers from its CPU affinity at start, so the container's
entrypoint is a small static launcher that sets the affinity and then execs
`oxicache-server`. podman's default seccomp profile blocks `io_uring_setup` (the server exits
with `Function not implemented`); the container runs with that profile plus `io_uring_setup`,
`io_uring_enter` and `io_uring_register` allowed.

### At the CPU ceiling

The server on CPU 0 (one worker), `oxicache-cli bench --batch 1` on CPUs 2–11, keys prefilled,
12 s runs, three rounds; medians. CPU per request is CPU 0's busy time in `/proc/stat` (user,
system, irq, softirq) over the requests; CPU 0 was 100 % busy in every run. Resident memory is
sampled every second: the peak, and at the end of the run where it differs.

| profile | req/s | µs of the core per request | resident memory |
|---|---|---|---|
| 400k keys, 256 B, GETs, 64 × 16 | 1.61M | 0.623 | 146–147 MiB |
| 400k keys, 256 B, GETs, 256 × 1 | 159k | 6.29 | 146–147 MiB |
| 400k keys, 256 B, 30 % SETs, 64 × 16 | 1.46M | 0.684 | 146–147 MiB |
| 400k keys, 256 B, 30 % SETs, 256 × 1 | 159k | 6.30 | 146–147 MiB |
| 400k keys, 1 KiB, GETs, 64 × 16 | 1.12M | 0.891 | 444 MiB |
| 400k keys, 1 KiB, 30 % SETs, 64 × 16 | 1.00M | 0.997 | 444 MiB |
| 40k keys, 16 KiB, GETs, 64 × 16 | 242k | 4.14 | 717–719 MiB, 696–698 at the end |
| 40k keys, 16 KiB, 30 % SETs, 64 × 16, `--capacity 256M` | 236k | 4.23 | 311–312 MiB, 290–301 at the end |

Every GET hit, except in the evicting 16 KiB row: 38.6 % of its GETs hit. The memory peaks
come before the first trim: the prefill's 16-key batches of 16 KiB values leave about 20 MiB
free in glibc's heap, which the first tick gives back.

A full 256 MiB cache, as in round 31: `--capacity 256M`, 4M keys of 256 B, 10 s of SETs at
64 × 16, then 30 s at 64 × 16 with 30 % SETs over uniformly drawn keys. 1.63M req/s (1.62–1.64M),
0.614 µs per request, 780,335 entries held (19.5 % of the GETs hit), 258 MiB resident after the
fill and through the 30 s, in all three rounds.

### Production traces

The replays of rounds 32 and 35 (`bench/hitratio`, the first 2M lines of Meta's `mc-1` and of
Wikimedia's `text-0`, 400k of warm-up), against the server alone, pinned to four CPUs (four
workers and four shards). Miss ratio / byte miss ratio over the measured GETs, the entries held
and the resident memory at the end of the replay (peak in parentheses):

| trace | budget | miss ratio | entries | resident memory |
|---|---|---|---|---|
| Meta `mc-1` | 16 MiB | 0.2226 / 0.1889 | 9,697 | 45 MiB (45) |
| Meta `mc-1` | 64 MiB | 0.1423 / 0.0912 | 39,845 | 102 MiB (103) |
| Meta `mc-1` | 256 MiB | 0.0956 / 0.0300 | 183,427 | 291 MiB (295) |
| Wikimedia `text-0` | 256 MiB | 0.8426 / 0.7738 | 6,337 | 357 MiB (358) |
| Wikimedia `text-0` | 1 GiB | 0.7207 / 0.6046 | 26,401 | 1,225 MiB (1,229) |

The budget counts live entries (each its slab chunk plus 24 bytes of index and queue slots),
and it is full in every row; what is resident beyond it is not charged to it.


## Round 37: the capacity bounds what the entries hold (2026-12-19)

Round 36 left the server's memory above its capacity: 1,225 MiB resident for 1 GiB on Wikimedia's
trace, 357 MiB for 256 MiB, 102 MiB for 64 MiB on Meta's. The capacity charged live entries
(slab chunk + 24 B of slots), and nothing charged the rest. Measured at the end of the 1 GiB
Wikimedia replay: the slab had carved 776 MiB, of which 152 MiB were free chunks in size classes
the mix of sizes had moved away from; glibc held 413 MiB for the values over 64 KiB and 421 MiB
resident. Now the capacity bounds all of it, the way memcached's `-m` bounds its slab pages.

### Spans, shared by every size class

The slab (`crates/core/src/slab.rs`) no longer carves chunks of every class from one region.

- **A class owns spans**: a power of two of 16 KiB units, sized per class so that a span holds at
  least 4 chunks and leaves at most 1/16 of itself over at its end (2-3 % on average). Spans are
  split from and merged back into a buddy pool over one reserved stretch of address space, made
  usable 8 MiB at a time on huge pages, as the regions were.
- **Spans go back to the pool once empty, for any class.** Chunks free up in eviction order,
  scattered over a class's spans, so every quarter of a second `slab::maintain` picks the
  emptiest spans of each class that has more than a span and a magazine batch of chunks free and
  marks them *evacuating*: their free chunks leave the class's list, chunks freed into them are
  parked. `Cache::relocate` moves the entries left in them: for each chunk it reads the hash in
  the header (atomic, since the chunk may be reused meanwhile), takes that shard's mutex, finds the
  entry by its address in the index (`Index::find_ptr`, no key read), copies it to a chunk outside
  the evacuating spans and puts the copy in its index and queue slot. The old copy is freed once
  readers are done with it. Readers never wait, and a moved entry keeps its place in the policy:
  memcached's `slab_reassign` evicts these entries instead.
- **Huge pages are drained and given back whole.** When the free spans inside huge pages still
  partly in use come to more than a huge page and 1/128 of what is resident, the least used huge
  pages are drained (their spans evacuated, new spans kept out of them), and free spans of a huge
  page or more go back to the kernel with `MADV_DONTNEED`, a whole huge page at a time: no huge
  page in use is split, which is what cost 3-8 % on 8-64 KiB GETs in the reverted release
  experiment.
- **Thread caches hold less, and not for good**: a magazine refill moves 16 KiB of chunks (still
  32 chunks up to 512 B), not 64 KiB, and the thread that moves entries, and each worker on its
  one-second tick, hands its cached chunks back. The mover frees the old copies and never
  allocates from its cache, so before that the spans holding them could never be emptied.
- **A write evicts within its own size class when it can.** When the tail to evict is of another
  slab class than the entry room is made for, one of the next 16 entries of that queue that is of
  the class and would leave as well when its turn came is evicted instead: its chunk is the one the
  new entry takes, as memcached evicts within the class that needs room, and none is left free in
  a class nobody is writing to. 64 and 256 entries were tried and did worse on Meta's trace (0.169
  at 64 MiB): they reach entries too young to leave.

### The budget charges what is resident

`Cache::rebalance` (every 250 ms, on the crawler thread, which now always runs in the server)
sets the shards' budgets to the capacity less what the entries hold beyond themselves:

- the slab's spans that live entries do not fill: free chunks, the thread caches, the ends of spans;
- free spans of the pool in resident huge pages, beyond one huge page: any class can take those
  without the process growing, and a small cache can fill the huge pages it has;
- glibc's free heap that is still resident, mostly the room of large values gone: resident memory
  less the slab's less what glibc has handed out (`mallinfo2`, looked up at run time), above
  what it was at the first call, read before a `malloc_trim` and held while it comes down
  (half-life about 3 s). It starts at 1/16 of the capacity, for the first round of evictions.

So the slab's resident memory, plus glibc's resident memory around large entries, plus the
entries' slots, stays within the capacity and a huge page. Below a capacity of twice one span per
class in use, that is the limit instead: every class in use keeps a span however small the cache,
as memcached gives every class a page whatever its `-m`. The budgets never go below half the
capacity.

Tried and dropped: letting a write that lands in a chunk already free take the budget it frees
up at once, instead of evicting for it until the next rebalance (memcached fills a class's free
chunks before it evicts). Between two rebalances the credit outran the corrections: Wikimedia at
256 MiB went to 445 MiB resident.

### Production traces

Every round of rounds 32 and 35, oxicache alone, this build against round 36's, one replay at a
time or two, four workers and four shards, in this container (4 vCPU). Resident memory sampled
every second: at the end of the replay, its peak, and its range once warm. memcached's numbers
(1.6.24 `-t 4`, same machine) are from round 37's first pass.

| trace | budget | miss / byte miss, round 36 | round 37 | RSS MiB, round 36 | round 37: end (peak), once warm | memcached |
|---|---|---|---|---|---|---|
| Wikimedia `text-0` | 256 MiB | 0.843 / 0.774 | 0.859 / 0.799 | 352 (359) | 260 (278), 259-271 | 269 |
| Wikimedia `text-0` | 1 GiB | 0.721 / 0.605 | 0.729 / 0.614 | 1,205 (1,224) | 1,016 (1,076), 995-1,038 | 1,039 |
| Wikimedia `text-0` | 4 GiB | 0.545 / 0.412 | 0.552 / 0.418 | 4,489 (4,494) | 4,076 (4,125), 4,074-4,115 | 4,120 |
| Meta `mc-1` | 16 MiB | 0.222 / 0.191 | 0.259 / 0.232 | 45 (47) | 29 (39), 31-35 | 44 |
| Meta `mc-1` | 64 MiB | 0.142 / 0.091 | 0.160 / 0.115 | 96 (101) | 68 (72), 66-72 | 69 |
| Meta `mc-1` | 256 MiB | 0.096 / 0.030 | 0.097 / 0.032 | 286 (291) | 256 (262), 251-260 | 263 |

memcached misses 0.876 / 0.837, 0.774 / 0.694, 0.595 / 0.475, 0.140 / 0.164, 0.131 / 0.113 and
0.097 / 0.035, in the table's order.

- **Memory stops growing on every row and stays within the capacity**, at or under memcached's
  once warm. The process is 3.7 MiB empty (memcached 5.1). The peaks are the first round of
  evictions, a second or so after the cache first fills.
- **Miss ratios rise by what round 36 held beyond its capacity**: Wikimedia keeps its lead
  over memcached on both ratios, Meta 256 MiB is even with it on requests and ahead on bytes.
- **Meta 16 and 64 MiB lose to memcached on requests** (round 36 already did at 64 MiB).
  Meta's values touch some 110 of the 128 classes, and every class holds a span partly empty, the
  larger classes 256 KiB to 2 MiB of it, while glibc holds the 80 values over 128 KiB: at 64 MiB
  the entries get about 45 MiB. memcached evicts within the class that needs room, so its pages
  stay full, and it held 39 MiB of pages at `-m 16`. The same-class eviction above recovers a
  little of it, within the replay's run-to-run spread (about 0.005).

**Twitter.** CMU's mirror of the full traces (`ftp.pdl.cmu.edu`) could not be reached from this
container, so these are the trace repository's 1M-request samples (`TW_SOURCE=sample`), 200k of
warm-up: a smoke test, at sizes of about 15 % and 60 % of each sample's footprint.

| cluster (footprint) | budget | miss / byte miss, round 36 | round 37 | items, round 36 / 37 | RSS MiB, round 36 / 37 |
|---|---|---|---|---|---|
| 44 (9 MiB, 46 B) | 2 MiB | 0.314 / 0.308 | 0.334 / 0.329 | 17.6k / 13.4k | 6 / 6 |
| 44 | 8 MiB | 0.223 / 0.216 | 0.234 / 0.227 | 70.3k / 58.6k | 13 / 12 |
| 52 (55 MiB, 236 B) | 8 MiB | 0.350 / 0.285 | 0.368 / 0.300 | 26.6k / 19.4k | 16 / 13 |
| 52 | 32 MiB | 0.269 / 0.214 | 0.273 / 0.217 | 110k / 97.7k | 40 / 36 |
| 24 (74 MiB, 718 B) | 16 MiB | 0.152 / 0.157 | 0.165 / 0.171 | 22.0k / 17.9k | 24 / 21 |
| 24 | 64 MiB | 0.094 / 0.096 | 0.095 / 0.097 | 85.3k / 79.3k | 71 / 68 |
| 29 (163 MiB, 667 B) | 32 MiB | 0.456 / 0.323 | 0.482 / 0.363 | 44.0k / 28.8k | 45 / 37-44 |
| 29 | 128 MiB | 0.387 / 0.218 | 0.392 / 0.225 | 181k / 161k | 140 / 130 |
| 45 (53 MiB, 129 B) | 8 MiB | 0.853 / 0.680 | 0.855 / 0.685 | 41.6k / 34.9k | 14 / 13 |
| 45 | 32 MiB | 0.832 / 0.636 | 0.834 / 0.639 | 165k / 150k | 37 / 35 |

At these sizes the process's own few MiB and a span per class are a large share of the capacity,
and round 36 held its live entries to the capacity on top of them. The first pass of this round
held half as many items on most of these rows: the budget sat at its floor of half the capacity.
Free spans inside the resident huge pages were charged though any class could use them, small
classes kept 64 KiB spans, and the thread that moves entries cached the chunks it freed for good,
so the spans holding them were never emptied. All three are fixed above. Cluster 29 at 32 MiB
still sits at the floor: its values touch some 100 classes, and the larger ones each keep a
span almost empty.

### The synthetic traces

`bench/hitratio/run.sh`'s workloads over TCP, 4M requests, at its 27,344K budget (100k
200-byte records in round 36):

| workload | zipf | onehit | scan | shift | loop | decay | lfu | queue | turn | busy |
|---|---|---|---|---|---|---|---|---|---|---|
| round 36 | 0.1973 | 0.5956 | 0.5507 | 0.2460 | 0.5506 | 0.4770 | 0.7541 | 0.4189 | 0.5656 | 0.4478 |
| round 37 | 0.1999 | 0.5966 | 0.5507 | 0.2460 | 0.5507 | 0.4808 | 0.7565 | 0.4189 | 0.5678 | 0.4511 |

Round 37 holds 95k items in 30 MiB to round 36's 100k in 31 MiB: what the thread caches and the
partial span hold is now charged.

### At the CPU ceiling

Round 36's profiles on this 4-vCPU container: the server on CPU 0 (one worker), `oxicache-cli
bench` on CPUs 1-3, keys prefilled, 10 s runs; CPU 0 was 98-99 % busy in every run. Requests per
second, round 36's build against this one, alternated, the order swapped in the last runs. This VM
is noisy: one build's runs of one profile spread over 10-20 %.

| profile | round 36 | round 37 |
|---|---|---|
| 400k keys, 256 B, GETs, 64 × 16 | 146k, 149k, 176k, 150k | 148k, 143k, 182k, 147k |
| 400k keys, 256 B, GETs, 256 × 1 | 231k, 256k, 233k | 229k, 237k, 258k |
| 400k keys, 256 B, 30 % SETs, 64 × 16 | 140k, 124k, 152k | 125k, 122k, 134k, 141k |
| 400k keys, 256 B, 30 % SETs, 256 × 1 | 223k, 224k, 236k | 266k, 228k, 230k |
| 400k keys, 1 KiB, GETs, 64 × 16 | 70.0k, 70.3k, 67.3k, 70.5k | 69.3k, 74.0k, 68.4k, 65.4k |
| 400k keys, 1 KiB, 30 % SETs, 64 × 16 | 64.3k, 63.8k, 78.2k | 64.3k, 64.0k |
| 40k keys, 16 KiB, GETs, 64 × 16 | 11.2k, 9.7k, 9.6k | 11.8k, 9.9k |
| 40k keys, 16 KiB, 30 % SETs, 64 × 16, `--capacity 256M` | 22.8k, 19.8k, 21.6k | 21.5k, 19.6k, 20.0k |
| `--capacity 256M`, 4M keys, 256 B, 30 % SETs, 64 × 16 | 141k, 144k, 154k | 142k, 164k, 146k |

No change beyond the noise. The crawler thread, which shares CPU 0 here, used 1-3 of the
run's 1,000 ticks. The evicting 16 KiB row stays at 266-267 MiB for its 256 MiB (290-298 before),
and 33-34 % of its GETs hit instead of 38.5 %; the full 256 MiB cache holds 750k entries in
253-255 MiB (780k in 258 MiB), and 18.7 % of its GETs hit (19.5 %).

The server exports the slab's state: `oxicache_slab_mapped_bytes` (resident), `_held_bytes`
(spans classes hold), `_free_bytes` (free chunks in them) and `oxicache_slab_evacuating_spans`.


## Round 38: one pool for every size, chunks as long as their entries, the process held to its capacity (2026-12-19)

Round 37 made the capacity bound the memory the entries hold, and paid for it in hit ratio: at
the end of the Meta replay at 64 MiB its entries were charged 40.9 MiB of the 64, at the end of
the Wikimedia one at 256 MiB, 190.6 MiB. The rest was resident and held no entry. Where it was,
in round 37's own counts at the end of an in-process replay of Meta's trace at 64 MiB: 10.0 MiB
of free chunks in the 40.6 MiB the size classes held (some 110 classes in use, each with a span
of its own partly empty, and up to two refills of chunks per class in every thread's cache), 3.1
MiB taken off for glibc's free heap around the values over 64 KiB, and the padding inside the
chunks (up to 1/16) on top. This round is about not having that memory to charge, and then
about the process never coming to more than memcached does at the same limit, at its peaks and
not only at the end of a run.

### The slab

`crates/core/src/slab.rs`, again. What changed, and why:

- **No class owns memory.** Round 37's classes took spans from a shared pool but each still held
  its own, so the slab held a partly empty span for every class in use however few entries the
  class had. Now a chunk is carved, when its class has none free, from one pool of free extents
  (byte ranges inside the 2 MiB huge pages), the smallest that fits first; free extents that
  touch merge. What the slab holds idle no longer grows with the number of sizes in use.
- **A chunk is as long as its entry**, rounded up to 32 bytes: 2,048 classes, one per length up
  to 64 KiB, not 128 with up to 1/16 of padding. Nothing needed classes to be few once they
  stopped owning spans. The class is now a `u16` in the entry header, which stays 32 bytes: the
  queue and the two stage bits, all written only under the shard's mutex, share a byte.
- **Above 2 KiB a freed chunk goes back to the pool**, and any size can use it. Not at once: it
  waits in its class's list for an entry of exactly its length, which costs a lock and a pop and
  is what a cache of one value size always finds; when the pool cannot serve some chunk, every
  such list is emptied into it (a bitmap says which have anything). A chunk carved for these
  sizes takes an extent that is up to 1/16 longer than it needs whole, so that the few bytes
  over are not left between two chunks where nothing could use them.
- **Up to 2 KiB, chunks are carved a few at a time and stay their class's**, with the
  per-thread caches in front as before (2 KiB of chunks a refill now, 16 KiB in round 37).
  These lists drift apart from what is wanted over time, and the slab turns them back into pool
  by evacuating spans, as round 37 did, with two differences. A span is a fixed 256 KiB window
  of the arena, not a class's property: a chunk belongs to the span it starts in, a bitmap of
  chunk starts and the class kept in each chunk say what the span holds, and a chunk whose
  reference count reads zero has no entry to move. And spans are picked by what is gained per
  byte moved, only while the lists hold more than 1/64 of what is resident (1/8 while the cache
  is not full) and only if a span gives back at least 1/8 of what has to move.
- **The emptiest huge pages are still emptied and given back whole** when the pool holds more
  than a huge page and 1/128 of what is resident; that is also what brings scattered free
  extents together.
- **A cache under 128 MiB takes and gives back memory 256 KiB at a time, on small pages.** With
  huge pages up to 2 MiB is free in the slab at any time, and making room means emptying a whole
  one: at 16 MiB the server held 12.0 MiB of entries that way and 13.8 MiB this way (measured
  before the budget made room for the process's peaks, below). Its page tables fit in the CPU
  cache: a 100 MiB cache of 256-byte values, 2M keys, served 2.01M requests a second on one
  core, against round 36's 2.03M on huge pages (three runs each, 1.99-2.05M and 2.01-2.05M).

### Values over 64 KiB

These lived in glibc's heap, where the holes they left stayed resident until `malloc_trim` found
whole pages in them, and round 37 measured the process to take that off the capacity. They now
get whole pages of their own (`crates/core/src/large.rs`) from one reserved stretch of address
space, and the pages go back with `MADV_DONTNEED` the moment the entry is freed: what large
entries make resident is their length rounded up to 4 KiB, whatever order they come and go in,
and there is nothing to measure.

New pages have to be zeroed and mapped, which costs more than the copy: 128 KiB written into
fresh pages took 37 µs here, 21.5 µs with the pages asked for in one call first
(`MADV_POPULATE_WRITE`), and 6.4 µs into pages already resident. So the pages are populated in
one call, and 1/64 of the large entries' bytes may stay resident after their entries are gone
for the next ones to take (the tightest range that fits, the rest of it kept). The Wikimedia
replay in process at 256 MiB took 17.2 s with no pages kept and 10.0 s with 1/64, against 9.9 s
for round 37; keeping 1/16 took 8.3 s and cost 0.0009 of miss ratio, 1/64 costs 0.0002.

### The budget, and the process's peaks

`Cache::rebalance` still takes what is resident and holds no entry off the shards' budgets every
quarter of a second. The entries are charged their chunk or their pages, plus slots; the slab
says how much of it is resident and how much of that is pool; the large entries' pages are
counted as they are handed out. Taken off the capacity: the pool, free chunks of the small
classes and what the threads cache, memory retired and not freed yet, the pages kept for large
entries.

That bounds what the entries hold when the thread looks. It does not bound the process between
two looks, and a server given a capacity close to what its machine has is killed for the peak,
not for the average. The first build of this round ended its replays within 3 MiB of memcached
and peaked up to 28 MiB over it (1,067 against 1,039 at 1 GiB). Two things made the peaks:

- **Memory the slab had free but could not give back.** When the mix moves from values under
  64 KiB to values over it, entries leave the slab and pages are taken for the large ones at
  once, while the slab returns memory a whole huge page at a time, each emptied by moving what
  lives in it. At the 1 GiB peak 61 MiB of the slab was pool. Now the cache tells the slab what
  the entries' memory may come to, and when a large entry or a newly touched huge page takes it
  past that by more than 1/128 of the capacity, the whole 4 KiB pages inside free extents go back
  to the kernel then and there (`Pages::shed`, longest extents first; they stay in the pool and
  fault back in when carved). That splits huge pages, which is why it waits for the margin.
- **The rest of the process**: receive buffers, frames being read, answers being written. 12 to
  20 MiB in the Wikimedia replay, 41 MiB with 64 connections pipelining 16 KiB values. Round 37
  charged it as it stood at each look; the first build of this round did not charge it at all.
  Now the budget is steered by the peak itself: the kernel's own high-water mark (`VmHWM`, reset
  at each look, so nothing between two looks is missed) is held against the capacity plus what
  the program took when it started plus 2 MiB. A quarter of what the peak is over is kept back
  from the budget each time; an eighth of the room under it is let go each time. The budget
  settles where the peaks just fit, so room is left for buffers as they turn out to be needed and
  the cache gets it back when they go.

Also:

- **The budget goes down at once and up 1/64 of the capacity at a time**, and starts 1/16 short:
  up to there it goes back as soon as the memory allows, past it only while the entries are at it.
- **Round 37's floor is gone** (twice a span per class in use, below which the capacity was not
  enforced: 28.6 MiB for Meta's sizes, so its 16 MiB row ran at 34 MiB resident, 41 at its peak).
- **Entries retired with 1 KiB or more of key and value are handed to the collector every 128 KiB**, not
  every 1 MiB: with four workers, megabytes of dead values were resident and uncharged.
- **Round 37's eviction within the size class is removed.** With freed chunks back in the pool it
  changes nothing (in process, on and off: 0.2264 and 0.2246 at Meta 16 MiB, 0.1432 both at
  64 MiB, 0.8446 and 0.8445 on Wikimedia at 256 MiB), and the policy evicts in its own order.

### Tried and dropped

- **Lists for every class and evacuation alone** (the first version: round 37 with shared
  spans). A freed chunk served only its class until its span was evacuated, so with 96 classes
  of large chunks nearly every write carved new memory and nearly every eviction left a chunk
  to compact: 15.5 GiB moved in the 2M-request Wikimedia replay at 256 MiB, and 13 MiB of pool
  waiting for spans to empty. Returning large chunks to the pool brought that to 3.5 GiB, and
  the server moves 1.1 GiB.
- **Sixteen or thirty-two classes per doubling in the shared pool, instead of exact lengths.**
  Within 0.001 of each other and of exact lengths on every trace: what padding saves, the pool
  loses to extents too short for anything. Exact lengths are kept because there is less to them.
- **Other ways to fit a chunk into the pool**: taking an extent up to 1/8 or 1/4 longer whole,
  or splitting only extents that leave at least half a chunk. Between 0.8446 and 0.8453 on
  Wikimedia at 256 MiB, all of them.
- **Keeping extents of 128 KiB or more ready** by evacuating the fullest spans ahead of need. It
  doubled what was moved (7.6 GiB) and as many new huge pages were touched: the entries moved
  out of a span need holes as large as the ones that were missing.
- **Not charging the rest of the process** (the capacity as the entries' memory alone, as
  memcached's `-m` is its slab pages). The best miss ratios of the round, 0.1443 at Meta 64 MiB
  and 0.8454 at Wikimedia 256 MiB, and peaks 5 to 28 MiB over memcached's. Dropped for the peaks.
- **Charging the growth of the rest of the process at its peak, held and let go over 10 s**
  (round 37's rule on the high-water mark). It kept back what had been needed once for long
  after: the 256 KiB profile below ended at 171 MiB resident of its 256, 13 % of its GETs hitting.
  Steering by the peak against a fixed limit ends it at 258 MiB and 16 %.
- **A second chance that weighs size**, again (round 35): a tail larger than `k` times the mean
  entry moves on only with odds `(k x mean / cost)^a`. In process, miss / byte miss:

  | | Meta 64 MiB | Meta 256 MiB | Wikimedia 256 MiB | Wikimedia 1 GiB |
  |---|---|---|---|---|
  | as it is | 0.1429 / 0.0921 | 0.0959 / 0.0306 | 0.8464 / 0.7795 | 0.7234 / 0.6079 |
  | k 1, a 1 | 0.1344 / 0.1181 | 0.0910 / 0.0419 | 0.8432 / 0.7966 | 0.7241 / 0.6345 |
  | k 1, a 0.5 | 0.1353 / 0.1157 | 0.0908 / 0.0413 | 0.8436 / 0.7916 | 0.7231 / 0.6253 |
  | k 1, a 0.25 | 0.1371 / 0.1106 | 0.0922 / 0.0406 | 0.8442 / 0.7863 | 0.7229 / 0.6179 |
  | k 8, a 0.5 | 0.1389 / 0.1083 | 0.0928 / 0.0388 | 0.8458 / 0.7786 | 0.7231 / 0.6071 |
  | k 4, a 0.25 | 0.1386 / 0.1067 | 0.0926 / 0.0384 | 0.8463 / 0.7797 | 0.7228 / 0.6074 |
  | memcached | 0.1348 / 0.1117 | 0.0976 / 0.0344 | 0.8763 / 0.8370 | 0.7750 / 0.6952 |

  Still one line, requests for bytes. Only the strongest takes Meta's 64 MiB row from memcached
  on requests, in process and before the budget gives room to buffers, and it gives memcached
  the bytes there and at 256 MiB, where the policy as it is wins both. Not kept.

### Production traces

The replays of rounds 35 to 37 (`bench/hitratio`, the first 2M lines of Meta's `mc-1` and of
Wikimedia's `text-0`, 400k of warm-up) over TCP, four workers and four shards, in a 4-vCPU
container, three replays at a time, with memcached 1.6.24 `-t 4` on the same machine. Miss ratio
/ byte miss ratio:

| trace | limit | round 36 | round 37 | round 38 | memcached |
|---|---|---|---|---|---|
| Meta `mc-1` | 16 MiB | 0.2225 / 0.1900 | 0.2633 / 0.2384 | 0.2523 / 0.2247 | (0.1406 / 0.1641) |
| Meta `mc-1` | 64 MiB | 0.1423 / 0.0904 | 0.1595 / 0.1168 | 0.1468 / 0.0977 | **0.1348** / 0.1117 |
| Meta `mc-1` | 256 MiB | 0.0956 / 0.0303 | 0.0981 / 0.0322 | **0.0960 / 0.0306** | 0.0976 / 0.0344 |
| Wikimedia `text-0` | 256 MiB | 0.8430 / 0.7752 | 0.8598 / 0.8001 | **0.8486 / 0.7829** | 0.8763 / 0.8370 |
| Wikimedia `text-0` | 1 GiB | 0.7206 / 0.6041 | 0.7289 / 0.6146 | **0.7243 / 0.6085** | 0.7750 / 0.6952 |
| Wikimedia `text-0` | 4 GiB | 0.545 / 0.412 | 0.552 / 0.418 | **0.5470 / 0.4131** | 0.595 / 0.475 |

Resident memory in MiB, at the end of the replay and at its peak. Round 38 and memcached are
sampled ten times a second, rounds 36 and 37 once a second, which misses short peaks:

| trace | limit | round 36 | round 37 | round 38 | memcached | round 38's peak against memcached's |
|---|---|---|---|---|---|---|
| Meta `mc-1` | 16 MiB | 42 (46) | 34 (41) | 19 (25) | 44 (44) | -19 |
| Meta `mc-1` | 64 MiB | 98 (102) | 71 (73) | 68 (71) | 69 (69) | +2 |
| Meta `mc-1` | 256 MiB | 292 (294) | 258 (260) | 259 (264) | 263 (263) | +1 |
| Wikimedia `text-0` | 256 MiB | 359 (361) | 273 (277) | 258 (267) | 268 (268) | -1 |
| Wikimedia `text-0` | 1 GiB | 1,223 (1,230) | 1,036 (1,046) | 1,027 (1,040) | 1,039 (1,039) | +1 |
| Wikimedia `text-0` | 4 GiB | 4,489 | 4,076 (4,125) | 4,094 (4,120) | 4,120 | 0 |

The 4 GiB row's rounds 36 and 37 and memcached are round 37's measurements (three such servers
do not fit this machine at once).

- **The peak is memcached's to within 2 MiB on every row, and does not grow with the limit**:
  the process is held to the capacity, the 3.8 MiB it takes empty and 2 MiB. At the end of a
  replay it is 1 to 26 MiB under memcached.
- **Of the misses round 37 added, this round keeps a sixth to a half** (three quarters at Meta
  16 MiB), at peaks that are lower than round 37's on five rows of six. What it gives up against
  round 36 is the room the peaks need: round 36 was 30 to 190 MiB over its capacity.
- **Against memcached it misses less on four rows of six and fewer bytes on five.** Meta at
  64 MiB loses on requests by 9 % and wins on bytes by 13 %, as round 35 found and for its
  reason; the 16 MiB row compares 25 MiB with the 44 MiB memcached holds whatever its `-m`.
- **What is moved** to keep it so: 170 to 320 MiB in the Meta replays (3.5M requests), 1.0 to
  1.8 GiB in the Wikimedia ones, whose 1.7M fills write 44 GiB. The replays took the same time
  as round 36's, within 2 %.

**Twitter**, the repository's 1M-request samples as in round 37 (200k of warm-up; CMU's mirror
of the full traces accepts a connection from here and then sends nothing). Miss / byte miss:

| cluster | limit | round 36 | round 37 | round 38 | items, 36 / 37 / 38 | RSS MiB at the end, 36 / 37 / 38 |
|---|---|---|---|---|---|---|
| 44 | 2 MiB | 0.3135 / 0.3080 | 0.3402 / 0.3354 | 0.3250 / 0.3198 | 17.6k / 13.4k / 15.3k | 6 / 6 / 6 |
| 44 | 8 MiB | 0.2235 / 0.2156 | 0.2357 / 0.2281 | 0.2257 / 0.2179 | 70.3k / 57.4k / 66.2k | 13 / 12 / 12 |
| 52 | 8 MiB | 0.3528 / 0.2867 | 0.3679 / 0.2995 | 0.3606 / 0.2930 | 26.8k / 19.1k / 19.1k | 17 / 13 / 11 |
| 52 | 32 MiB | 0.2687 / 0.2138 | 0.2726 / 0.2166 | 0.2711 / 0.2160 | 110k / 97.1k / 108k | 40 / 36 / 36 |
| 24 | 16 MiB | 0.1520 / 0.1569 | 0.1657 / 0.1713 | 0.1552 / 0.1602 | 22.0k / 17.8k / 21.2k | 25 / 21 / 20 |
| 24 | 64 MiB | 0.0935 / 0.0957 | 0.0952 / 0.0974 | 0.0939 / 0.0960 | 85.3k / 79.0k / 83.7k | 72 / 68 / 68 |
| 29 | 32 MiB | 0.4537 / 0.3196 | 0.4830 / 0.3653 | 0.4572 / 0.3252 | 44.0k / 28.9k / 41.7k | 46 / 36 / 37 |
| 29 | 128 MiB | 0.3871 / 0.2183 | 0.3916 / 0.2253 | 0.3878 / 0.2193 | 181k / 152k / 177k | 140 / 134 / 135 |
| 45 | 8 MiB | 0.8526 / 0.6796 | 0.8554 / 0.6858 | 0.8537 / 0.6821 | 41.7k / 34.6k / 40.1k | 15 / 13 / 12 |
| 45 | 32 MiB | 0.8324 / 0.6361 | 0.8338 / 0.6393 | 0.8326 / 0.6366 | 165k / 150k / 162k | 37 / 35 / 36 |

Between rounds 36 and 37 on every row, at round 37's memory.

The same samples against memcached 1.6.24 (`TW_SOURCE=sample twitter.sh run`, both given the
same limit, side by side; a separate run, so oxicache's figures differ from the table above by
its run-to-run spread). Miss / byte miss, items held, and resident memory at its peak, sampled
ten times a second:

| cluster | limit | oxicache | memcached | items, oxicache / memcached | peak RSS MiB, oxicache / memcached |
|---|---|---|---|---|---|
| 44 | 2 MiB | **0.3263 / 0.3212** | 0.3487 / 0.3488 | 13.5k / 19.7k | 7 / 7 |
| 44 | 8 MiB | **0.2256 / 0.2178** | 0.2297 / 0.2225 | 65.9k / 72.1k | 12 / 13 |
| 52 | 8 MiB | **0.3549** / 0.2880 | 0.3684 / **0.2728** | 23.8k / 31.7k | 13 / 24 |
| 52 | 32 MiB | **0.2709 / 0.2160** | 0.2903 / 0.2309 | 108k / 80.0k | 38 / 37 |
| 24 | 16 MiB | **0.1551 / 0.1601** | 0.2681 / 0.2842 | 20.9k / 18.0k | 21 / 26 |
| 24 | 64 MiB | **0.0939 / 0.0960** | 0.1016 / 0.1047 | 83.8k / 69.3k | 69 / 71 |
| 29 | 32 MiB | **0.4568 / 0.3242** | 0.4899 / 0.3733 | 41.0k / 36.2k | 37 / 41 |
| 29 | 128 MiB | **0.3877 / 0.2192** | 0.3931 / 0.2269 | 170k / 158k | 135 / 136 |
| 45 | 8 MiB | **0.8535 / 0.6817** | 0.8814 / 0.7430 | 39.1k / 23.1k | 13 / 17 |
| 45 | 32 MiB | **0.8326 / 0.6366** | 0.8388 / 0.6497 | 164k / 135k | 37 / 40 |

Fewer misses than memcached on all ten rows and fewer byte misses on nine, at a peak that is
memcached's or lower on nine (1 MiB over on cluster 52 at 32 MiB). memcached holds more than its
limit at the small sizes, a page per slab class: 24 MiB for `-m 8` on cluster 52.

### The synthetic traces

`bench/hitratio/run.sh`'s workloads over TCP, 4M requests, at its 27,344K budget:

| workload | zipf | onehit | scan | shift | loop | decay | lfu | queue | turn | busy |
|---|---|---|---|---|---|---|---|---|---|---|
| round 36 | 0.1974 | 0.5957 | 0.5506 | 0.2460 | 0.5506 | 0.4770 | 0.7545 | 0.4189 | 0.5653 | 0.4473 |
| round 37 | 0.2005 | 0.5965 | 0.5507 | 0.2460 | 0.5507 | 0.4817 | 0.7559 | 0.4188 | 0.5677 | 0.4504 |
| round 38 | 0.1986 | 0.5965 | 0.5507 | 0.2460 | 0.5506 | 0.4795 | 0.7554 | 0.4190 | 0.5648 | 0.4489 |

Round 38 holds 96.3k items in 30 MiB resident, round 36 100k in 32 MiB, round 37 94.2k in 30 MiB.

`run.sh` itself, with memcached (`-m 29`) and the exact LRU of 100k items beside this build:

| workload | zipf | onehit | scan | shift | loop | decay | lfu | queue | turn | busy |
|---|---|---|---|---|---|---|---|---|---|---|
| oxicache | **0.1985** | **0.5958** | **0.5507** | **0.2460** | **0.5506** | 0.4791 | **0.7556** | **0.4188** | 0.5668 | **0.4479** |
| memcached | 0.2226 | 0.6468 | 0.5689 | 0.3132 | 0.5760 | 0.4922 | 0.8092 | 0.4337 | 0.6116 | 0.4745 |
| exact LRU | 0.2338 | 0.6634 | 0.6062 | 0.2504 | 0.6062 | **0.4573** | 0.8275 | 0.4427 | **0.5499** | 0.4608 |

Fewer misses than memcached on all ten, by 3 to 21 %, with 30 to 31 MiB resident at the peak
against memcached's 35. The exact LRU, which holds 100k items to oxicache's 96k here, is ahead
on `decay` and `turn`, as before.

### At the CPU ceiling

The server on CPU 0 (one worker), `oxicache-cli bench --batch 1` on CPUs 1-3, keys prefilled,
8 s runs, the three builds alternated three times, in the same container. Requests per second
as the range of the three runs; where the cache is full, the share of GETs that hit and the
resident memory at the end and at its peak (sampled 20 times a second).

| profile | round 36 | round 37 | round 38 |
|---|---|---|---|
| 400k keys, 256 B, GETs, 64 x 16 | 1.15-1.26M | 1.22-1.27M | 1.18-1.31M |
| 400k keys, 256 B, GETs, 256 x 1 | 172-192k | 163-183k | 175-205k |
| 400k keys, 256 B, 30 % SETs, 64 x 16 | 1.05-1.20M | 1.08-1.15M | 1.05-1.12M |
| 400k keys, 256 B, 30 % SETs, 256 x 1 | 176-196k | 173-195k | 189-203k |
| 400k keys, 1 KiB, GETs, 64 x 16 | 888-937k | 897-920k | 864-968k |
| 400k keys, 1 KiB, 30 % SETs, 64 x 16 | 770-873k | 734-928k | 774-917k |
| 40k keys, 16 KiB, GETs, 64 x 16 | 168-183k | 163-178k | 165-187k |
| 40k keys, 16 KiB, 30 % SETs, 64 x 16, `--capacity 256M` | 340-351k, 38.6 %, 307 (314) MiB | 364-366k, 30.1 %, 265 (298) MiB | 357-377k, 34.2 %, 260 (262) MiB |
| 4M keys, 256 B, 30 % SETs, 64 x 16, `--capacity 256M` | 1.50-1.52M, 19.3 %, 265 (267) MiB | 1.49-1.51M, 18.2 %, 254 (256) MiB | 1.41-1.63M, 19.3 %, 262 (262) MiB |
| 4k keys, 256 KiB, 30 % SETs, 16 x 4, `--capacity 256M` | 28-29k, 25.5 %, 328 (631) MiB | 34-36k, 16.0 %, 262 (308) MiB | 34-35k, 16.0 %, 258 (323) MiB |

- **No change in requests per second beyond this VM's noise**, which is wide (another run of the
  first row gave 1.49-1.59M for all three builds). A cache of one value size takes the paths it
  took before: a chunk from the thread's cache up to 2 KiB, from its class's list above.
- **The 16 KiB row is where the peak rule shows**: 41 MiB of the process there is buffers of 64
  pipelining connections, and the cache makes room for them. It holds the process to 262 MiB,
  where round 37 peaked at 298 and round 36 at 314, and hits more than round 37.
- **The 256 KiB row's peak is its prefill**: 64 connections each sending 4 MiB batches. Frames
  being read are memory no cache can evict its way out of within the quarter second; round 36
  reached 631 MiB there. The cache gives way afterwards and comes back to its capacity.

### Against memcached at the CPU ceiling

`bench/memtier/compare.sh`, three rounds: each server on CPU 0, oxicache driven by `oxicache-cli
bench` and memcached 1.6.24 by memtier_benchmark 2.x over its binary protocol, keys prefilled,
µs of the server's CPU per request. (The script printed oxicache's hit ratio wrong with SETs in
the mix, dividing a ratio already taken over GETs; fixed.)

| profile | oxicache | memcached |
|---|---|---|
| 400k keys, 256 B, GETs, 64 x 16 | 1.49M req/s, 0.583 µs | 485k req/s, 2.060 µs |
| 400k keys, 256 B, GETs, 256 x 1 | 197k req/s, 5.03 µs | 130k req/s, 7.72 µs |
| 400k keys, 256 B, 30 % SETs, 64 x 16 | 1.35M req/s, 0.681 µs | 541k req/s, 1.845 µs |
| 400k keys, 256 B, 30 % SETs, 256 x 1 | 202k req/s, 4.94 µs | 138k req/s, 7.28 µs |
| 400k keys, 1 KiB, GETs, 64 x 16 | 1.05M req/s, 0.950 µs | 386k req/s, 2.598 µs |
| 40k keys, 16 KiB, GETs, 64 x 16 | 180k req/s, 5.58 µs | 132k req/s, 7.61 µs |

Less CPU per request on all six: 1.4 to 1.5 times less unpipelined and at 16 KiB, 2.7 to 3.5
times less pipelined, as in round 31.

### Memory per record

`bench/hitratio/mem.sh 256`: both given 256 MiB and filled with unique keys until they evict.

| value | oxicache: items, RSS MiB | memcached: items, RSS MiB |
|---|---|---|
| 16 B | 2,987k, 249 | 2,796k, 277 |
| 100 B | 1,450k, 257 | 1,398k, 269 |
| 200 B | 951k, 262 | 883k, 269 |
| 500 B | 432k, 250 | 447k, 266 |
| 1,000 B | 237k, 251 | 227k, 264 |
| 4,000 B | 61.9k, 249 | 58.9k, 262 |

More items in less memory on five rows; at 500 B, 3 % fewer items in 16 MiB less (the fill
arrives in 16-key batches from pipelining connections, and the budget makes room for them).

### Attacked

The design was then attacked for memory that grows or sits idle. What worked, and what was done:

- **Values announced and never sent.** 40 connections each sent a SET header for a 60 MiB value
  and nothing else, 13 bytes apiece: 2,403 MiB resident on a 1 GiB server, until they closed.
  The pages of a value over 64 KiB were asked for when its length arrived (the one-call populate
  above). Now an entry whose value is still to arrive is reserved, and its pages are asked for
  64 KiB ahead of what has been received and counted as they come: the same attack leaves the
  server at 6 MiB. Throughput on 256 KiB SETs is unchanged (33.6-33.8k against 33.9-34.0k).
- **A handle kept on one entry per unit.** 134 handles on 3 KiB entries, 402 KiB in all, and
  everything deleted: 232 MiB stayed resident for an empty cache, since a unit goes back whole
  or not at all and free pages inside one went back only over the limit. Now, once the pool has
  been over what units are emptied for through an emptying given up and tried again (16 s), the
  free pages go back as they are: 3 MiB resident, the handles still readable.
- **A reader that keeps its epoch pin**, not fixed and older than this round: nothing evicted
  meanwhile can be freed, so 1 GiB written under a held pin made 1,064 MiB resident on a 64 MiB
  cache, back to 32 MiB when the pin went. The server's workers pin for one batch; an embedder
  that holds a guard, or a thread stopped while pinned, has no bound.

What held: 20 clients pipelining 40 GETs of 4 MiB values and reading nothing (164 MiB before,
172 after every key was overwritten under them); 5 and 10 % of one small size deleted evenly
with the rest kept hot and only another size written (free chunks back to 1-4 MiB of 240);
every other 3 KiB entry deleted and 6 KiB ones written, which fit no hole (256 MiB at the peak
of a 256 MiB cache, 60 MiB moved); and 40 s of four threads writing, deleting and checking
every byte of values from 30 B to 360 KiB while entries moved (111k values read, none wrong).

Repeated runs of the 1 GiB Wikimedia row since give peaks of 1,040 to 1,048 MiB against
memcached's 1,039: the table above has the low end of that spread.

### What is not covered

- The full Twitter traces (unreachable, above), and no machine but this 4-vCPU VM: the numbers
  compare builds side by side and do not line up with round 36's tables from the Ryzen.
- Miri and the sanitizers were not run on the new slab.
- A burst of large requests can still take the process over its limit for the quarter second
  before the budget follows, as the 256 KiB row shows; what is bounded is what the cache holds
  and how long the process stays over.
- `VmHWM` is reset by the cache's thread four times a second, so it no longer tells an operator
  the process's peak since start.

The server's `/metrics` now give the slab's state as `oxicache_slab_mapped_bytes` (resident),
`_pool_bytes` (of that, free for any size), `_free_bytes` (free chunks only their class takes),
`oxicache_slab_evacuating_spans`, `oxicache_slab_moved_bytes_total` and, for the entries over
64 KiB, `oxicache_large_bytes`; `oxicache_slab_held_bytes` is gone.

## Round 39: what memcached does that we did not (2026-12-19)

memcached 1.6's source was read for tricks that save memory or CPU per item, and each one
oxicache did not already have in some form was tried here, one commit each. Most of its
tricks were already here, or better: a 32-byte header against its 48, hits that set a flag
instead of moving an item (its FETCHED/ACTIVE bits, with the store skipped when the flag is
set already), counters on a line per thread without a locked add (memcached takes a mutex per
GET), the coarse clock read only for entries with a TTL, receive buffers lent only while
input is in them, answers to a burst of pipelined requests in one send, a SET's value received
straight into its entry. What was left:

| from memcached | here | kept |
|---|---|---|
| the hash table expands a bucket at a time, in a thread of its own (`assoc.c`) | the index doubled all at once under the shard mutex | yes, with two smaller changes found on the way |
| a response points at the item it holds (`resp->item`, an iovec into slab memory) | a hit of 1 KiB or more was queued as `Bytes::from_owner(entry)`, which boxes the handle | yes |
| a TEMP queue: items with a TTL under 61 s are never bumped, only reclaimed | CAR treats every entry alike | no |
| no stored hash, the key length in one byte | a 32-byte header with the hash in it | no (upper bound measured, below) |
| chunks rounded to 8 bytes | to 32 | to 16 |
| `noreply` / quiet mode | every item of a batch is answered | no (upper bound measured, below) |

Method as in earlier rounds, on the same 4-vCPU VM: an engine microbenchmark in process
(builds alternated, three or four pairs), the server on one or two CPUs with the load on the
others, and `bench/hitratio` for hit ratios. Run-to-run spread on this VM is wide: the server
at its CPU ceiling moves by up to 20 % between runs of one build.

### The index grows without a pause

When a shard's index reached 7/8 of its slots it was replaced by one twice its size, built
under the shard mutex: every live entry placed again by its hash, which is in the entry's
header, so one cache miss per entry, one after another. One shard of 32-byte values, the
slowest of 8M inserts:

| build | slowest insert | inserts over 1 ms, in total | 8M inserts |
|---|---|---|---|
| round 38 | 457-580 ms | 0.90-1.09 s | 3.6-4.2 s |
| + the headers of the bucket 8 ahead prefetched | 307-387 ms | 0.61-0.70 s | 3.3-3.8 s |
| + the index on huge pages | 263-335 ms | 0.54-0.61 s | 3.1-3.4 s |
| + the entries moved a few buckets per write | **2.2-3.6 ms** | **22-30 ms** | 3.4-3.7 s |

- **Prefetching ahead** (`GROW_AHEAD`): 2, 4, 8 and 16 buckets ahead were tried; 8 and 16 are
  equal, 2 and 4 a little behind.
- **Huge pages for the index.** The bucket arrays were mapped on small pages (only the slab's
  arena was advised `MADV_HUGEPAGE`), and a lookup lands on a random bucket: past a few MiB of
  index nearly every one was a dTLB miss and a page walk. Arrays of a huge page or more are now
  mapped on a huge page boundary and advised. 4M keys of 100 B, four pairs: single GET hits
  358-446 → 339-386 ns at one thread, 340-412 → 327-384 at four; overwrites 673-700 →
  577-657 ns; 16-key batches level (their prefetches hide the walks). Resident memory follows
  the same curve (the arrays are all touched either way).
- **Moving entries along with the writes**, as memcached's hash table expands: the doubled
  table takes over at once, the old one stays readable, and every insert and remove moves two
  of its buckets over. Each step is inside the readers' seqlock (the one that already covered
  cuckoo displacement), so a lookup that misses while one runs looks again; readers search the
  old table, then the new, while a resize is under way. Writes find a key in either table: a
  replacement takes its slot where it is, an eviction leaves its ghost there, and ghosts are
  dropped as their buckets are moved. If an entry cannot be placed in the new table (only
  colliding hashes could make that happen) everything is placed at once, as before, right
  away rather than at the next growth, so that a stuck resize does not have every write retry
  it. And an insert whose buckets in the old table hold an entry of its tag moves those
  buckets first (one insert in some 4,000 during a resize): without that, keys of one hash
  written during a resize could fill the new table's two buckets for it while an entry of
  that hash was still in the old table, which then fitted nowhere, and a rebuild of any size
  could not place it either. Moving every insert's old buckets first did the same but cost
  10-20 % of the inserts' time during a resize. A doubled
  table takes seven inserts per old bucket to fill again, so two buckets per write finish long
  before the next resize.
- **A resize that writes stop moving.** The first version moved buckets only on writes. A cache
  filled and then only read kept searching two tables for good: GET hits 358-360 → 429-438 ns,
  16-key batches 82-84 → 106-112 ns per key, with the resize left half done. memcached has a
  thread for this; here the crawler thread moves 256 buckets of each shard per step (some
  25 µs under the mutex, skipped if a writer holds it) and steps every millisecond until every
  resize is done: a shard of 1M entries in about 0.2 s.

Through the server, on two CPUs, 16 connections of one SET in flight each, writing new keys
for 10 s while the index keeps doubling (`lat`, a closed-loop client of the framed protocol;
three pairs):

| | requests/s | p99.99 | slowest | requests over 10 ms |
|---|---|---|---|---|
| before | 210-221k | 2.5-3.5 ms | 35-37 ms | 64-81 |
| after | 185-221k | 1.4-2.0 ms | 4.2-8.2 ms | 0 |

With 30 % SETs on 3M keys the slowest request went from 8.8-10.6 ms to 4.3-5.1 ms. Miss ratios
in process on the synthetic, Meta, Wikimedia and Twitter traces moved by 0.0013 at most, within
the hasher's run-to-run spread (ghosts now leave the old table as it empties, not all at once).

### A large GET value is queued as its entry's handle

A hit of 1 KiB or more went into the answer as `Bytes::from_owner(entry)`: a box for the handle,
so a `malloc` and a `free` per value, beside the entry's own reference. The answer writer now
holds such a body as a pointer, a length and the entry handle with the function that releases
it (`FrameWriter::put_held`), as memcached's response holds its item. Queuing and writing a
4 KiB value, the two ways alternated in one binary:

| | `from_owner` | handle |
|---|---|---|
| one thread, 10k keys | 77-84 ns | 50-51 ns |
| four threads, 10k keys | 108-114 ns | 74-86 ns |
| four threads, one key | 783-1045 ns | 538-644 ns |

Through the server on one CPU, 1 KiB and 4 KiB GETs at 8 x 16 pipelined: within the spread
(the server spends 0.9-1.5 µs a request; the saving is some 25 ns of it).

### Short TTLs: memcached's TEMP queue, not kept

The replays drop TTLs, since a replay runs far faster than the trace's time. For this test a
temporary replay mode (not kept, as the rule it measured was not) moved the in-process engine's
clock to each request's trace time (`Cache::advance`), gave writes the TTL the trace records and
a fill its key's last written TTL, and stepped the crawler on that clock. Meta's `mc-1` records TTLs from 5 s to 2 days over
its 54 minutes; at 256 MiB 118k of its entries expire beside 150k evicted. Miss ratios with
TTLs honoured are those without them to within 0.0003.

The TEMP rule as CAR can have it: an entry due to expire within a threshold is evicted when it
reaches a tail, whatever its hits, so it is never moved to FREQUENT. Meta `mc-1`, three runs
each, miss ratio:

| threshold | 16 MiB | 64 MiB | 256 MiB |
|---|---|---|---|
| none | 0.2212-0.2233 | 0.1419-0.1425 | 0.0956-0.0958 |
| 10 s | 0.2224-0.2230 | 0.1420-0.1425 | 0.0957 |
| 61 s (memcached's) | 0.2231-0.2235 | 0.1425-0.1428 | 0.0957-0.0960 |
| 300 s | 0.2232 | 0.1444 | 0.0966 |
| 61 s, no ghost | 0.2241 | 0.1431 | 0.0961 |

Nothing gained, and more misses from 300 s on. memcached's TEMP queue also saves it the bumps
of its LRU lists; a hit here is already a flag store, so there is nothing for it to save.
Twitter's samples cover minutes and their shortest TTLs are an hour, so they cannot show it.

### A smaller header: upper bound only

memcached does not store an item's hash (it recomputes it) and keeps the key length in a byte.
A 24-byte header here would mean dropping the stored hash, which the slab's compactor reads
from chunks that may be in reuse while it looks (that is why it is an atomic in the header),
or limiting keys to 64 KiB and packing several fields. Before building either, the engine was
charged as if every header were 8 bytes shorter (`charge` rounding `size - 8`), which is the
most it could give in hit ratio:

| | as it is | 8 bytes less | |
|---|---|---|---|
| Meta 16 MiB | 0.2223 | 0.2205 | -0.0018 |
| Meta 64 MiB | 0.1422 | 0.1415 | -0.0007 |
| Twitter 44, 2 MiB | 0.3135 | 0.3113 | -0.0022 |
| Twitter 44, 8 MiB | 0.2236 | 0.2221 | -0.0015 |
| Twitter 29, 32 MiB | 0.4543 | 0.4531 | -0.0012 |
| synthetic, Wikimedia, larger sizes | | | within 0.0004 |

Chunks are rounded to the slab's step, so 8 bytes less only changes the entries that sit just
above a step. Not worth giving up the stored hash for.

### Chunks in 16-byte steps

memcached rounds chunks to 8 bytes; these were rounded to 32 so that the 32-byte header never
crossed a cache line. At 16 (and 32 at least, so that the class the slab reads at byte 22 is
always inside a chunk) half the padding goes again, and a header crosses a line in one of the
four positions a chunk can start at.

`bench/hitratio/mem.sh 256`, server, two runs each:

| value | 16 B | 50 B | 70 B | 100 B | 140 B | 200 B | 300 B | 500 B | 1,000 B | 4,000 B |
|---|---|---|---|---|---|---|---|---|---|---|
| step 32, items | 3,035-3,043k | 1,748k | 1,748k | 1,433-1,444k | 1,224k | 944-949k | 703-704k | 444k | 244-248k | 63.6-64.6k |
| step 16, items | 3,029-3,038k | **1,906-1,933k** | 1,748k | 1,419-1,458k | 1,224k | 920-942k | 704k | 449-450k | 247k | 63.9-64.9k |

A value size gains where its entry lands just above a multiple of 32 (50 B: 103-byte entries,
112-byte chunks instead of 128); elsewhere the two are the same chunk. Miss ratios, in process
and over TCP (two runs each over TCP):

| | step 32 | step 16 |
|---|---|---|
| Twitter 44, 2 MiB, in process | 0.3135 | **0.3056** |
| Twitter 44, 8 MiB, in process | 0.2234 | **0.2176** |
| Twitter 44, 2 MiB, server | 0.3251-0.3271 | **0.3167-0.3178** |
| Twitter 52, 8 MiB, server | 0.3549-0.3650 | 0.3625-0.3654 |
| Twitter 29, 32 MiB, server | 0.4571-0.4580 | 0.4557-0.4568 |
| Twitter 24, 45, server | level | level |
| synthetic zipf / lfu / turn, in process | 0.1971 / 0.7533 / 0.5662 | 0.1956 / 0.7521 / 0.5637 |
| Meta, Wikimedia, in process | | within 0.0005 |

Cluster 52 at 8 MiB spreads that much in both builds. CPU: GETs, overwrites and evicting
writes in process with 56-byte values (112-byte chunks, so a quarter of the headers across two
lines), and the server on one CPU with 248-byte values (304-byte chunks) at 30 % SETs (median
0.698 against 0.695 µs a request) and GETs, all within the spread. Peak resident memory of the
Twitter replays level, now and then 1-3 MiB higher.

A harness note: an engine driven without the crawler thread must call `Cache::relocate`, or
spans picked for evacuation never empty. The first measurement of the 16-byte step without it
held 30 % fewer items.

### Quiet answers: upper bound only

memcached's `noreply` (and its meta protocol's quiet mode) spares a pipelined text command its
answer, and with it a write. Here the answers to a burst of pipelined requests already go out in
one send, so a quiet flag would only take 5-byte answers out of that send: 1.6 ns each against
the 715-840 ns of the SET they answer (0.2 %), measured in process. Not worth a protocol change
in both clients.

### This round's build against round 38's

The server on CPU 0, `oxicache-cli bench --batch 1` on CPUs 1-3, keys prefilled, 6 s runs, the
two builds alternated three times (the 16 KiB row seven): requests per second and µs of the
server's CPU per request, as ranges.

| profile | round 38 | round 39 |
|---|---|---|
| 400k keys, 256 B, GETs, 64 x 16 | 1.50-1.75M, 0.549-0.562 | 1.49-1.63M, 0.517-0.530 |
| 400k keys, 256 B, GETs, 256 x 1 | 211-249k, 4.00-4.72 | 240-290k, 3.44-4.15 |
| 400k keys, 256 B, 30 % SETs, 64 x 16 | 1.30-1.58M, 0.612-0.686 | 1.20-1.83M, 0.515-0.763 |
| 400k keys, 256 B, 30 % SETs, 256 x 1 | 217-244k, 4.10-4.57 | 214-282k, 3.54-4.64 |
| 400k keys, 1 KiB, GETs, 64 x 16 | 1.02-1.39M, 0.716-0.969 | 1.15-1.39M, 0.713-0.866 |
| 40k keys, 16 KiB, GETs, 64 x 16 | 158-196k, 4.31-5.35 | 160-219k, 4.17-5.63 |

Level within this VM's spread on every row (the unpipelined rows move between 3.4 and 6.2 µs
from one run to the next for either build).

Meta `mc-1` and Wikimedia `text-0` over TCP (round 38's replays: 2M lines, 400k of warm-up),
miss / byte miss, resident MiB at the end and at the peak:

| trace | limit | round 38 | round 39 |
|---|---|---|---|
| Meta `mc-1` | 64 MiB | 0.1457 / 0.0955, 67 (71) | 0.1463 / 0.0987, 67 (71) |
| Meta `mc-1` | 256 MiB | 0.0961 / 0.0311, 259 (264) | 0.0961 / 0.0304, 260 (264) |
| Wikimedia `text-0` | 256 MiB | 0.8486 / 0.7828, 254 (269) | 0.8487 / 0.7833, 261 (269) |

`bench/hitratio/mem.sh 256`, with memcached 1.6.24 beside them:

| value | round 38: items, RSS MiB | round 39: items, RSS MiB | memcached: items, RSS MiB |
|---|---|---|---|
| 16 B | 2,982k, 246 | 2,993k, 249 | 2,796k, 277 |
| 50 B | 1,748k, 250 | **1,889k**, 260 | 1,766k, 277 |
| 100 B | 1,443k, 255 | 1,438k, 255 | 1,398k, 269 |
| 200 B | 941k, 261 | 924k, 258 | 883k, 269 |
| 500 B | 444k, 258 | **453k**, 262 | 447k, 266 |
| 1,000 B | 248k, 261 | 246k, 262 | 227k, 264 |
| 4,000 B | 64.6k, 259 | 64.9k, 260 | 58.9k, 262 |

More items than memcached in less memory on every row now: at 50 B round 38 held 1 % fewer
than memcached, and at 500 B (round 38's 3 % fewer in its own table) it is level to 1 % more.

## Round 40: four small items from Valkey and Dragonfly (2026-12-19)

Valkey's and Dragonfly's sources were read for tricks oxicache lacks; four of the small ones
were tried here, each measured alone against the commit before it, one commit per item kept.

| from | here | kept |
|---|---|---|
| Valkey copies a reply's string below 16 KiB (`min-string-size-avoid-copy-reply`), referencing it only above | a GET value of 1 KiB or more was queued as its entry's handle | yes, copied below 1.5 KiB |
| Dragonfly prefetches a lookup's bucket before matching (`Segment::FindIt`) | `Table::find` scans the home bucket, then the alternate | no |
| Dragonfly sets `TCP_DEFER_ACCEPT` on its listeners | a connection was accepted, admitted and armed before its first byte | yes |
| Valkey's batch prefetch takes the keys of every command | `prefetch_ahead` warmed GET and SET keys, not DEL | yes |

The same 4-vCPU VM as earlier rounds; the load generators share it with the server over
loopback. Server runs put the server on CPU 0 (one worker) or CPUs 0-1 (two workers) with
`taskset`, the load on the remaining CPUs, and report µs of the server's CPU (user + system,
from `/proc/<pid>/stat`) per request, since requests per second mostly follow the load
generator. Builds alternated, a fresh server per run, keys prefilled. Spread is wide: one build's
runs move by 20-40 % on the pipelined rows, and that VM noise is why most rows below need five to
eleven runs a side. Two load generators were written for this round and not kept: an in-process
harness over `oxicache-core` and the server's `dispatch`, and a raw-socket client of the framed
protocol (blocking threads) for connection churn, DEL mixes and silent connections, since
`oxicache-cli bench` sends neither DELs nor closes connections. None of the four changes the
engine's eviction or what an entry is charged, so hit ratios were not rerun.

### GET values under 1.5 KiB copied into the answer

`value` queued a hit of 1 KiB or more as its entry's handle (`put_held`, round 39): a locked add on
the entry's header, the output chunk split so the value gets a piece and an iovec of its own,
and a locked sub when the send completes. Round 4 set the 1 KiB threshold for glibc-allocated
`Arc` entries under tokio; it had not been measured again under the slab and io_uring.

The sweep: the threshold was read from an environment variable in one build, and each value size
run with the value copied and with it held. A threshold of T copies every row below it. 64
connections x 16 single GETs in flight, uniform keys (400k keys of 1 KiB, fewer of the larger
sizes, so about 400 MiB in all) on one worker, and one hot key on two workers, five runs each,
server µs per request, median and range:

| value | uniform, held | uniform, copied | hot key, held | hot key, copied |
|---|---|---|---|---|
| 1 KiB | 0.898 (0.840-0.946) | **0.720** (0.652-0.780) | 0.885 (0.730-0.901) | **0.766** (0.650-0.799) |
| 2 KiB | 0.959 (0.721-1.206) | 1.130 (0.979-1.325) | 0.976 (0.902-1.110) | 0.816 (0.722-1.090) |
| 4 KiB | 1.302 (1.196-1.471) | 1.991 (1.735-2.271) | 1.117 (1.013-1.177) | 1.122 (0.992-1.366) |
| 8 KiB | 1.881 (1.763-2.382) | 3.193 (2.399-3.665) | 1.669 (1.617-1.799) | 1.788 (1.752-2.344) |
| 16,000 B | 3.473 (3.107-3.674) | 5.586 (4.038-6.250) | 2.646 (2.311-3.118) | 4.109 (3.659-5.011) |

Copying wins at 1 KiB and loses on uniform keys from 2 KiB up, by more as values grow: Valkey's
16 KiB does not carry over. Its reply buffer is written once per event loop turn, where a copy
here also costs a second pass in the kernel's send, from a chunk the user-space copy just pulled
in. The hot-key rows show little of the refcount's cost because only two workers share the key
and the load generator is the bottleneck; in process, four threads queuing one hot 1 KiB value
take 716-738 ns each held and 51-57 ns copied, the locked add and sub bouncing the header's line
between cores (round 28's effect).

To place the crossover between 1 and 2 KiB, an in-process harness did what the server's send
path does: 16 values queued, copied or held, then `writev` to a loopback TCP socket that another
thread drains, CPU time of the sending threads (user + kernel) per value, three runs:

| value | uniform, 1 thread | uniform, 2 threads | hot key, 1 thread | hot key, 2 threads |
|---|---|---|---|---|
| 1,027 B | 1280 → 1210 ns | 1280 → 1144 | 445 → 363 | 582 → 428 |
| 1,300 B | 1154 → 1096 | 1090 → 1010 | 475 → 394 | 427 → 338 |
| 1,500 B | 1190 → 1151 | 1226 → 1231 | 418 → 388 | 493 → 420 |
| 1,800 B | 1200 → 1241 | 1296 → 1417 | 480 → 486 | 807 → 660 |
| 2,051 B | 1648 → 1738 | 1634 → 1796 | 915 → 887 | 836 → 801 |
| 4,099 B | 1867 → 1886 | 2056 → 2255 | 1520 → 1588 | 1664 → 1524 |
| 16,003 B | 5505 → 5703 | 6550 → 6998 | 5162 → 4608 | 5056 → 4940 |

(held → copied, medians.) Copying is cheaper to 1.3 KiB everywhere, level at 1.5 KiB, and dearer
on uniform keys from 1.8 KiB. The step between 1.8 and 2 KiB in both columns is glibc's `memcpy`
moving to `rep movsb` at 2 KiB. Values under `COPY_VALUE_BELOW` = 1536 bytes are now copied;
from there up the handle is kept.

Through the server, against the commit before (the 2 KiB build for the first two columns, which
treats these sizes as the kept one does; 1.5 KiB is a stored value of 1,503 bytes):

| shape | before | after | runs |
|---|---|---|---|
| 1 KiB, uniform, 64 x 16 | 0.853 (0.683-1.252) | **0.744** (0.613-0.977) | 11 |
| 1 KiB, uniform, 16 x 4 batches of 16 GETs | 12.1 (10.9-13.9) µs a batch | **7.7** (7.4-9.1) | 5 |
| 1.5 KiB, uniform, 64 x 16 | 0.874 (0.699-1.252) | 0.916 (0.820-1.156) | 11 |
| 1.5 KiB, uniform, batches of 16 | 13.1 (11.9-13.7) | **11.8** (10.8-12.1) | 6 |
| 1.5 KiB, uniform, two workers | 1.127 (1.048-1.564) | 1.078 (1.028-1.555) | 5 |
| 1.5 KiB, hot key, two workers | 0.840 (0.732-1.287) | 0.845 (0.712-1.034) | 11 |
| 1.5 KiB, 30 % SETs | 0.971 (0.879-1.107) | 0.950 (0.940-1.242) | 5 |
| 2 KiB and 256 B (unchanged paths) | 1.037 / 0.636 | 1.030 / 0.685 | 5 |
| final build: 1 KiB, 64 x 16 | 0.948 (0.836-0.965) | **0.671** (0.639-0.779) | 3 |
| final build: 1 KiB, batches of 16 | 14.8 (13.2-15.2) | **8.3** (8.2-9.0) | 3 |

Batches gain most: each held value split the output chunk, so a batch of 16 went out in 33
pieces. Peak RSS is level on every row (the copies live in the 64 KiB output chunk).

### The alternate bucket prefetched in `Table::find`: not kept

A miss reads both of a key's buckets, and the alternate is anywhere in the table, so the
suggestion was to request its line before scanning the home bucket. In process, single-key
lookups through `Cache::get_in` and `Cache::del` of 4M keys of 100 B (a DRAM-resident index on
huge pages), six alternated pairs of processes, the first two of five repetitions in each
dropped (the first in a process ran up to twice as slow), median and range in ns:

| | before | after |
|---|---|---|
| GET miss, 1 thread | 246 (207-292) | 237 (210-287) |
| GET hit, 1 thread | 253 (208-290) | 246 (211-287) |
| DEL miss, 1 thread | 257 (212-286) | 240 (213-279) |
| GET miss, 4 threads | 226 (188-279) | 227 (169-274) |
| GET hit, 4 threads | 223 (190-270) | 235 (164-272) |
| DEL miss, 4 threads | 612 (479-756) | 585 (462-785) |
| 1,000 keys (in cache), GET hit / miss, 1 thread | 44.2 / 39.4 | 41.6 / 41.2 |

Within the spread everywhere. The two loads were never serialised: the second bucket's address
depends only on the hash, and the loop's branch on the first bucket's matches is predicted (no
match, on to the next), so the core issues the second load while the first is still in flight.
The prefetch only helps after a false tag match or a mispredict, and costs a wasted line on
every hit in the home bucket.

### `TCP_DEFER_ACCEPT` on both listeners

Every client of both front ends speaks first: an AUTH frame, a TLS ClientHello, an HTTP request.
With `TCP_DEFER_ACCEPT` the kernel completes the handshake but hands the connection to `accept`
only once data has arrived, so a peer that connects and says nothing takes no `--max-conns` slot.
The kernel counts the wait in SYN-ACK retransmissions and then accepts the connection on the
peer's next ACK anyway; the AUTH deadline starts then. Measured with `--max-conns 10`, 20
connections that send nothing, then a client that sends AUTH and a GET:

| defer | silent connections open 0.2 s | 2 s | 5 s, 10 s | 40 s |
|---|---|---|---|---|
| none (before) | not answered within 40 s | | | |
| 1 s (Dragonfly's) | answered in 0.3 ms | not answered within 40 s | not answered | |
| 30 s (kept) | | answered in 0.5 ms | answered in 0.8 ms (10 s) | not answered within 40 s |

Without it the client waits for the silent ones' AUTH deadlines: 30 s for the first ten, then the
next ten take their slots. At 1 s the silent connections are accepted 1-3 s in, so Dragonfly's
value protects a slot for only a second or two. The kept value is the AUTH deadline: five
retransmissions, accepted 31 s in, so a silent peer now spends 30 s waiting in the kernel and 30
s more under the AUTH deadline, instead of 30 s in a slot. A flood of silent peers fills the SYN
queue (1,024 here) before the slots, and the kernel then answers with SYN cookies, which serve a
client that speaks as before. Over TLS the ClientHello arrives with the connection, and the
handshake still counts against the AUTH deadline from accept. Four tests that opened silent
connections to exercise drains, deadlines and slot order now send a first byte (half a frame
header, the first byte of a TLS record, the blank line RFC 9112 lets a request lead with), and a
new test checks that a silent connection takes no slot.

Connection churn (connect, AUTH, GET, close, in a loop on 8 threads; HTTP: one `POST /get` with
`connection: close`; TLS 1.3 with a full handshake each), server on CPU 0, 8 alternated runs (5
of the 1 s build, 3 of the 30 s one; churn does not depend on the value), connections per second
and server µs per connection:

| | before | after |
|---|---|---|
| TCP | 17.0-29.4k, 37.2 (33.4-42.4) | 14.4-29.3k, 37.6 (33.5-46.4) |
| TCP, 32 threads (5 runs) | 21.0-29.8k, 32.7 (32.1-34.6) | 19.4-32.0k, 33.6 (30.3-34.9) |
| TLS | 1.15-1.51k, 676-766 | 1.03-1.62k, 642-780 |
| HTTP | 26.0-36.9k, 29.0-31.1 | 23.0-36.6k, 28.7-32.8 |

Level: what a short connection costs is its handshake, accept, session setup and close, and
the receive that now completes in the accept's turn instead of a later one saves too little of
it to show here. Kept for the slots, at no cost found.

### Pipelined DELs prefetched with the rest

`prefetch_ahead` warmed the lookups of the GET and SET frames in a pipelined burst, not DEL's, so
a DEL among them missed on its bucket and entry alone. DEL keys are now taken too.

In process, the server's `dispatch` behind `Cache::prefetch` exactly as `prefetch_ahead` calls it,
bursts of 16 frames, 4M keys of 100 B, the two key selections alternated in one binary (six runs
each), ns per frame:

| mix | GET/SET keys | and DEL keys |
|---|---|---|
| 30 % DEL, 30 % SET, 40 % GET | 249-529 | **211-305** |
| 30 % DEL, 30 % SET, 400k keys | 262-348 | **202-231** |
| DELs only | 190-643 | **102-170** |
| no DELs, 30 % SET | 193-260 | 194-254 |

Through the server on CPU 0, 32 connections pipelining 16 on CPUs 1-3 (the raw client), 1M keys
of 100 B, six alternated runs, server µs per request:

| mix | before | after |
|---|---|---|
| 30 % DEL, 30 % SET | 1.285 (1.174-1.516) | **1.139** (1.021-1.381) |
| DELs only | 1.207 (1.047-1.818) | **1.041** (0.882-1.200) |
| no DELs, 30 % SET | 1.050 (1.006-1.519) | 1.073 (0.885-1.694) |

Only workloads that pipeline DELs gain; the frames walked are the same, so nothing else changes.

## Round 41: three larger items from Valkey and Dragonfly (2026-12-20)

Three of the larger items the Valkey and Dragonfly reports suggested, each measured alone against
the commit before it, one commit per item kept.

| from | here | kept |
|---|---|---|
| Valkey prefetches the keys of many clients' commands before running any (`memory_prefetch.c`) | `prefetch_ahead` warmed one connection's pipeline; a batch of receives was served one lookup at a time | yes |
| Dragonfly runs a pipeline's consecutive single-shard commands as one hop per shard (`MultiCommandSquasher`) | `set_many`, `del_many` and pipelined SETs and DELs took a shard's mutex per write | yes |
| Valkey's housekeeping runs under a time budget per event-loop turn | the crawler woke every millisecond while a pass or a resize was under way | yes, 1 ms every 10 ms |
| Valkey's active expiry scans only keys with a TTL | a crawl pass read every entry header | yes, blocks with nothing due skipped |

The same 4-vCPU VM and method as round 40: the server pinned to CPU 0 (one worker) or CPUs 0-1
(two) with `taskset`, the load on the rest, server CPU (user + system from `/proc/<pid>/stat`) per
request, builds alternated, a fresh server per run, keys prefilled. A worker has one shard per CPU
it may run on, so one worker has one shard and two have two. This round also splits user from
system time: the first two items change only user-space work, and at unpipelined shapes the
kernel's 80-85 % of a request moves by more between runs than they can save. The crawler items
also read the crawler thread's own CPU and the workers' involuntary context switches from
`/proc/<pid>/task`. The in-process harnesses (round 40's, extended: a batch of one-request
connections, write batches on several threads, expiry with the real crawler thread) were not kept;
nor was a debug build that counted completions per batch.

### Lookups warmed across the connections of a completion batch

`prefetch_ahead` overlaps the lookups of one connection's pipeline, and does nothing for an input
of one frame. With many connections of one request each, every receive of a batch of completions
carried one lookup, and the worker served them in turn, each waiting out its bucket and entry
misses alone. Valkey batches the parsed commands of many clients and prefetches their keys before
running any (`memory_prefetch.c`); Dragonfly squashes a pipeline's commands for the same reason.

First, whether batches are more than one receive at all: a debug build counted the receives with
data in each `submit_and_wait` batch, 400k keys of 256 B, 10 % SETs, client on the other CPUs.

| shape | receives per batch (share of receives) |
|---|---|
| one worker, 256 x 1 | 32-63: 95 %; 16-31: 1 %; 8-15: 4 % |
| one worker, 64 x 2 | 32-63: 87 %; 16-31: 7 %; 8-15: 5 % |
| one worker, 16 x 1 | 8-15: 62 %; 4-7: 29 % |
| two workers, 256 x 1 (each) | 1: 17 %; 2-3: 20 %; 4-7: 33 %; 8-15: 21 %; 16-63: 9 % |

So a busy worker reaps tens of receives per wait. Before serving them, `Worker::warm` now looks at
each receive whose connection is open, not TLS, and will be served straight from the buffer (no
partial request kept, nothing held back), and asks its session for its keys (`Session::warm`). A
framed connection gives the keys of its complete frames if there are one or two; a deeper pipeline
is `prefetch_ahead`'s. The keys go to `Cache::prefetch` 32 at a time: one call per connection would
stall on each bucket, since the call reads the buckets it fetched. A hint only; HTTP and TLS
connections give none.

In process, the server's `dispatch` over a batch of one-request "connections", 1 shard of 4M keys
of 256 B (1.3 GB, DRAM-resident) unless noted, 10 % SETs, three runs each, ns per request:

| batch | served in turn | warmed first |
|---|---|---|
| 40 | 369-408 | **251-262** |
| 16 | 354-367 | **265-282** |
| 4 | 358-378 | 251-347 |
| 2 | 369-387 | 368-398 |
| 40, 400k keys | 287-377 | **227-293** |
| 40, 10k keys (in cache) | 109-110 | 105-108 |

Through the server, 4M keys of 256 B (prefilled 8 s, about 97 % hits), 10 % SETs, server on CPU 0
(or 0-1), the bench on the rest, eight alternated runs, server µs per request, median and range:

| shape | user, before | user, after | user + system, before | after |
|---|---|---|---|---|
| 256 x 1 | 0.714 (0.617-0.826) | **0.484** (0.465-0.926) | 4.47 (3.68-5.12) | 4.06 (3.51-6.68) |
| 64 x 2 | 0.510 (0.401-0.570) | **0.436** (0.365-0.535) | 2.58 (1.90-3.26) | 2.49 (2.27-2.70) |
| 256 x 1, two workers | 0.857 (0.684-1.137) | **0.780** (0.623-0.828) | 5.23 (4.44-6.00) | 5.37 (4.75-6.66) |
| 64 x 16 | 0.282 (0.244-0.328) | 0.276 (0.235-0.334) | 0.659 (0.584-0.726) | 0.641 (0.572-0.671) |

The user time the change can reach falls by a third at 256 x 1; the total is the kernel's (80-85 %
of it at these shapes), whose spread is wider than the gain, so it shows only in user time. Two
workers gain less: their batches are smaller. A first version took the first two frames of every
connection, deep pipelines included; its 64 x 16 user time came out at 0.340 against 0.297 (eight
runs). That may have been noise, but those keys are `prefetch_ahead`'s anyway, warmed again and
from further away, so connections with more than two frames are now left out.

### One hold of a shard's mutex per run of writes

`Cache::set_many` and `del_many` took a shard's mutex per entry, and pipelined single SETs and DELs
went to `set_ex` and `del` a frame at a time. Dragonfly groups consecutive single-shard commands of
a pipeline by shard and runs each group in one hop (`MultiCommandSquasher`). Round 9 dismissed
grouping because a batch of 16 over 16 shards takes about one lock per shard anyway; that was the
12-thread machine. The server makes one shard per CPU it may run on, so on this 4-vCPU VM a batch
meets each shard four times, and one or two workers have one or two shards.

Writes are now taken `WRITE_RUN` = 32 at a time; the entries of a run that fall in one shard are
stored, or its keys deleted, in one hold of its mutex (`Shard::store_many`, `Shard::del_many`), in
the order given, and the answers still go out one per item, in order. A shard sees its writes in
the same order as before, so what is stored, replaced, evicted and expired is unchanged: a test
drives two shards with the same 600 runs of 20 writes, hits and deletes, one through the run calls
and one call at a time, and compares their entries, queues, states and counts. The cap keeps a
hold to 32 entries for the shard's other writers. `FramedConn::serve` serves a run of two or more
pipelined SETs and SETEXs (a frame that does not parse ends it), or of DELs, the same way; the
client sent them without waiting for an answer, so it cannot tell the shards apart in time, and a
GET ends the run.

In process (the round 40 harness), threads writing batches of 16 random keys of 400k, 100 B
values, no eviction (4 GiB) or evicting (64 MiB), four alternated pairs of processes, ns per write
per thread (each thread's wall time), median and range:

| threads, shards | 16-SET batch, before | after | 16-DEL batch (+ its SETs), before | after |
|---|---|---|---|---|
| 1, 1 | 183 (144-244) | 137 (114-182) | 345 (241-369) | 297 (213-350) |
| 1, 4 | 168 (140-208) | 162 (115-204) | 305 (223-396) | 296 (266-353) |
| 2, 2 | 479 (399-878) | **319** (197-346) | 1427 (893-1547) | **919** (706-987) |
| 2, 4 | 391 (299-605) | **249** (210-284) | 1077 (787-1180) | **708** (478-877) |
| 4, 4 | 1157 (905-1254) | **527** (443-648) | 2245 (1966-2384) | **1374** (1019-1610) |
| 4, 16 | 521 (373-590) | 426 (302-600) | 1157 (847-1264) | 1034 (765-1173) |
| 1, 4, evicting | 232 (158-273) | 245 (162-288) | 290 (226-438) | 286 (236-428) |
| 4, 4, evicting | 1198 (1148-1539) | **895** (776-960) | 2346 (2096-2815) | **1603** (1494-1876) |
| 4, 16, evicting | 641 (588-892) | 605 (531-796) | 1205 (1085-1640) | 1160 (1000-1506) |

(The same processes' unchanged `set_ex` loop moved by up to 20 % between them, which is the noise
on the one-thread rows.) Several writers on few shards gain most: four threads on four shards
spent most of a write handing the shard's lines between cores, once per entry, and now once per
run. Sixteen shards gain a little, as round 9 found.

Through the server, 1M keys of 100 B, server on CPU 0 (or 0-1, or 0-3 shared with the bench),
six alternated runs, server µs per request (a batch of 16 counts as one), median and range:

| shape | user + system, before | after | user, before | after |
|---|---|---|---|---|
| batches of 16, 50 % SET, one worker | 3.92 (3.54-4.39) | 3.59 (3.50-4.10) | 3.35 (3.00-3.60) | 2.98 (2.84-3.45) |
| batches of 16, 50 % SET, two workers | 6.59 (5.92-7.15) | **4.91** (4.17-5.55) | 5.03 (4.48-5.30) | **3.74** (3.28-4.22) |
| batches of 16, all SET, four workers | 13.4 (11.7-15.1) | **11.4** (10.4-11.8) | 9.38 (8.22-10.44) | **8.18** (7.66-8.69) |
| 64 x 16 single SETs, one worker | 0.655 (0.539-0.735) | 0.657 (0.534-0.747) | 0.368 (0.314-0.419) | 0.360 (0.300-0.404) |
| 64 x 16 single SETs, two workers | 1.036 (0.849-1.087) | 1.037 (0.792-1.164) | 0.547 (0.468-0.555) | 0.497 (0.386-0.571) |
| 64 x 16, 50 % SET, two workers | 0.861 (0.829-0.943) | 0.837 (0.770-0.941) | 0.359 (0.341-0.377) | 0.370 (0.342-0.405) |
| 64 x 16, 10 % SET, one worker | 0.466 (0.422-0.504) | 0.504 (0.465-0.660) | 0.145 (0.138-0.158) | 0.146 (0.140-0.175) |
| 64 x 16 single SETs, two workers, 64 MiB (evicting) | 1.258 (1.133-1.369) | 1.292 (1.059-1.391) | 0.779 (0.707-0.802) | 0.754 (0.625-0.801) |

Batches gain with two and four workers. Pipelined single SETs gain a little user time on two
workers and nothing measurable in total: the bench's random mix makes runs short below 100 % SETs,
and the kernel's share of a pipelined SET is half its cost. Hit ratio over TCP (`bench/hitratio`,
whose client sends a chunk's SETs as batches; 2M requests, server on two CPUs) is the same within
the run-to-run spread, as the order argument says: miss ratio zipf 0.2102 / 0.2103, onehit 0.6136 /
0.6135, scan 0.5687 / 0.5643, shift 0.2488 / 0.2470.

### The crawler in bursts of 1 ms every 10 ms

While a TTL pass or an index resize was under way, the crawler thread slept 1 ms between steps of
256 queue slots (or buckets) per shard, so it woke a thousand times a second, on CPUs the workers
use; with short TTLs that is all the time (a pass waits at least 1 s after the last, and takes
1.6 s at 400k entries a shard). Round 20 measured a thread waking every millisecond at 7-9 % of a
single GET. Valkey runs its active expiry and rehashing under a time budget per event-loop turn.

The thread now loops over steps until 1 ms has passed or nothing is left to do, then sleeps 10 ms.
A step is what it was, so each hold of a shard's mutex is too. The budget was swept with the
constants read from the environment in one build. In process, 4 shards, the real crawler thread,
100 B values: 2M entries written with a 2 s TTL and then left alone (time from the deadline until
90 % / all are gone, and the crawler's CPU), and writers at a fixed rate on 2 s TTLs (entries held
beyond those the TTL keeps live, and crawler CPU per second):

| budget per 10 ms | burst: 90 % / all gone | burst CPU | 4M keys, 600k writes/s: excess, CPU | 400k keys, 150k/s, one shard: excess, CPU |
|---|---|---|---|---|
| a step per 1 ms (before) | 4.88-5.04 / 5.18-5.32 s | 841-971 ms | 80-81 %, 141-146 ms/s | 34.1 %, 42-46 ms/s |
| 300 µs | 8.66 / 9.56 | 660 | 130 %, 42 | |
| 500 µs | 7.75 / 8.47 | 821 | 109 %, 71 | 35.6 %, 54 |
| **1 ms** | 3.27-4.18 / 3.76-4.70 | 631-791 | 66-69 %, 102-105 | 31.1-31.8 %, 58-74 |
| 2 ms | 2.29 / 2.55 | 691 | 39 %, 182 | |

The old thread spent most of its time waking: at 4M entries it took 40 % more CPU than the 1 ms
budget and reclaimed less. The 200-500 µs the Valkey report suggested is a lower duty cycle than
the old thread really had (its 256-slot steps took 25-100 µs, the headers being DRAM misses), so
it fell behind. 1 ms is kept. On one shard of 400k entries it is a little more prompt and spends a
little more: its passes end sooner, so more of them fit between the 1 s waits.

Through the server on CPU 0 (the crawler shares it with the worker), 400k keys of 256 B, every
write with the TTL, 10 % SETs, server µs per request, the crawler's CPU, and the worker's
involuntary context switches, four alternated runs (median and range):

| shape | µs/request, before | after | crawler ms/s | switches/s |
|---|---|---|---|---|
| 2 s TTL, 256 x 1 | 4.68 (4.15-5.09) | **4.39** (4.03-4.53) | 70 → 36 | 305 → 37 |
| 2 s TTL, 64 x 16 | 0.597 (0.505-0.634) | **0.562** (0.529-0.592) | 38 → 13 | 306 → 56 |
| 1 h TTL, 64 x 16 | 0.611 (0.500-0.658) | 0.603 (0.566-0.741) | 15 → 1 | 307 → 47 |
| no TTL, a resize under way: 16 x 1 SETs of new keys | 4.61 (4.40-5.11) | 4.60 (4.45-4.90) | 7 → 7 | 149 → 91 |

(Five more runs a side with the swept build gave the same: 2 s TTL at 256 x 1, 4.96 → 4.38; crawler
65 → 32 ms/s.) Hit ratios are level, so entries expire as promptly where the bench reads them.

### The TTL crawl skips blocks with nothing due

A pass read the header of every entry in a shard that had ever held a TTL, under the mutex, to
test its deadline: with one-hour TTLs a pass found nothing, doubled its wait, and had streamed
every entry through the caches the workers share. Valkey scans only keys that have a TTL. Each
4096-slot `Fifo` block now keeps a bound on the deadlines of the entries put in it: the least
`deadline - 1` of every entry pushed into it or filled into one of its holes, `u64::MAX` for none.
It is never raised as entries leave, so it can only be early, and it is reset when the block is
recycled or the queue empties; compaction re-pushes the entries it keeps, which recomputes the
bounds. The crawl passes over a block whose bound is not below the clock without reading it,
counting it as one slot of its budget (so a hold stays short) and its slots as scanned (so the
pass's expired share, which sets the next wait, means what it did). 8 bytes per 4096 entries and a
compare per push.

In process, 4M entries of 100 B over 4 shards with the real crawler thread, two reader threads
on a fifth of the keys meanwhile, 20 s, three alternated pairs of processes, against the 1 ms
bursts above:

| entries | crawler ms/s, before | after | reader GET ns, before | after |
|---|---|---|---|---|
| all on a 1 h TTL | 10.5-11.0 | **0.5-1.0** | 369-375 | 347-387 |
| 1 % on a 2 s TTL, spread over every block | 11.5-13.0 | 9.0-9.5 | 348-383 | 376-393 |
| all on a 2 s TTL | 153-186 | **86-103** | 194-221 | 205-220 |

The first pass of the all-2 s row runs before anything is due, and is skipped. With 1 % of the
entries short-lived and spread evenly, every block has something due once they expire, and the
bound stays there: the case Valkey's per-key TTL index handles and this does not. The readers'
times move within the processes' spread.

Through the server on CPU 0, against the commit before, four alternated runs:

| shape | µs/request, before | after | crawler ms/s |
|---|---|---|---|
| 1 h TTL, 4M keys, 64 x 16 | 0.594 (0.563-0.653) | 0.570 (0.520-0.609) | 11.5 → 1 |
| 1 h TTL, 400k keys, 64 x 16 | 0.573 (0.548-0.578) | 0.577 (0.514-0.605) | 1 → 0.5 |
| 2 s TTL, 64 x 16 | 0.517 (0.474-0.576) | 0.534 (0.476-0.619) | 15.5 → 12 |
| 2 s TTL, 256 x 1 | 4.32 (4.05-5.36) | 4.38 (3.65-4.82) | 31.5 → 31 |

The crawler's work on long TTLs mostly goes; the server's CPU per request moves within its spread,
since after the 1 ms bursts a crawl over 4M entries was already about 1 % of a CPU.

## Round 42: the slab's locks above 2 KiB, and large frees off the workers (2026-12-20)

Two items from the Dragonfly and Valkey reports that were to be measured first and built only if
the measurement called for it.

| from | here | kept |
|---|---|---|
| Dragonfly allocates from a heap per thread (mimalloc) | every chunk above 2 KiB was taken from and given back to its class's list under that class's lock, carved under the pool's | yes: a per-thread cache bounded in bytes, and carving ahead for one size |
| Valkey's jemalloc purges freed pages on a background thread | `large::free` ran `MADV_DONTNEED` on the thread that dropped an entry over 64 KiB | no: it moved the work and saved none of it |

The same 4-vCPU VM and method as rounds 40 and 41: the server on CPU 0, CPUs 0-1 or all four
(sharing them with the load) with `taskset`, server CPU per request from `/proc/<pid>/stat`, the
crawler's and the workers' own from `/proc/<pid>/task`, builds alternated, a fresh server per run.
Two workers means two dedicated CPUs and the load on the other two; four workers share all four
with the load generator, which is where this VM shows contention least like a real machine (below).
`perf` is not installed here and the kernel offers no tracing, so where the time goes was measured
with a debug build (not kept) that counts, per lock site, the acquisitions, those that found the
lock held (`try_lock` failed) and the TSC cycles they then waited, and times each `madvise` call.
The load: round 40's raw-socket client, extended to send values of random lengths, 64
connections pipelining 16 for values of 4-16 KiB and 16 pipelining 2 above 64 KiB; and round 40's
in-process harness, with threads writing and reading values of given sizes through
`Cache::set`/`get_in` with the real crawler thread.

### Contention above 2 KiB: measured

In process, 20k keys over 4 shards (no eviction; a 64 MiB cache with 40k keys, evicting, gave the
same picture), ns per operation per thread, the share of the threads' time spent waiting for the
slab's locks, and the share of takes that found the class's lock held, three runs, median:

| values | writes | 1 thread | 2 threads | 4 threads |
|---|---|---|---|---|
| 4 KiB | 90 % | 690 | 1,489, 8 % waiting, 19 % held | 4,387, 42 %, 57 % |
| 4 KiB | 30 % | 295 | 542, 5 % | 1,289, 35 % |
| 16 KiB | 90 % | 1,702 | 1,458, 4 % | 3,545, 30 % |
| 16 KiB | 30 % | 526 | 636, 3 % | 1,350, 24 % |
| 4-16 KiB | 90 % | 1,580 | 2,419, 14 % | 3,945, 36 % |
| 4-16 KiB | 30 % | 622 | 892, 13 % | 1,364, 29 % |

With one value size it is the class's lock: every write takes it twice, once for its chunk and
once when its epoch flush frees the one it replaced, and all threads take the same one. With
values of many sizes (exact-length classes, 768 of them here) the class locks are spread out, but
the list of the length asked for is mostly empty, so the chunk is carved, and it is the pool's
lock, which every class shares, that they queue on.

Through the server, the share of the workers' CPU time spent waiting, three runs:

| values | SETs | 1 worker | 2 workers (class / pool) | 4 workers (shared CPUs) |
|---|---|---|---|---|
| 4 KiB | 90 % | 0.2 % | 7.2 % (3.6 / 3.7) | 65 % |
| 4 KiB | 30 % | 0.1 % | 2.2 % | 43 % |
| 16 KiB | 90 % | 0.2 % | 3.7 % (0.4 / 3.4) | 42 % |
| 16 KiB | 30 % | 0.1 % | 0.9 % | 22 % |
| 4-16 KiB | 90 % | 0.4 % | 6.9 % (0 / 6.9) | 53 % |
| 4-16 KiB | 30 % | 0.3 % | 2.2 % | 33 % |

Real at two workers on their own CPUs, and the four-worker column is mostly this VM: the waits
there are longer than the time the workers spent on a CPU, since a worker preempted by the load
generator while holding a lock makes the others park until it runs again. A machine with a core
per worker would sit between the two columns. Even with one value size, a fifth of the writes
carved from the pool: the large classes' lists are emptied into the pool whenever nothing there
fits a chunk (round 38), and the writes then find them empty until the frees catch up.

### A per-thread cache of chunks above 2 KiB

Each thread now keeps up to 32 free chunks above 2 KiB and 128 KiB of them (`Kept`, in the
magazines' thread-local). A free goes there; an allocation takes the newest kept chunk of its
length, or the shortest up to 1/16 longer (what carving may give it anyway); a miss refills from
the class's list, taking up to half the room left under the same lock; when the cache is full,
its older half goes back to the lists, a lock per class. 128 KiB is what a writer retires of large
values between two flushes (`FLUSH_BYTES`), so about what one flush frees. The bound is 1/1024 of
the capacity below 128 MiB (`slab::keep_for`, from `Cache::new`): what is kept is resident memory
no entry holds, which the cache charges against its budget as it does everything resident (round
38), so it bounds the process as before and costs a small cache little. Like the magazines, kept
chunks are not in any list's count: a span holding one cannot be released until the thread
flushes, which workers do every second and the crawler every pass. A thread that writes also
flushes once evacuations have begun: without that, an embedded cache of 256 MiB written values of
100 B to 60 KB at 30 MB/s by two threads that never flushed held 127 MiB of entries in up to
446 MiB resident for its first 20 seconds (249 in 262 with it, for 2.5 instructions a write).

A first version kept chunks one at a time (up to 128 KiB, without refills or spills by the half).
In process it halved the time per write at four threads, and in the server it changed nothing:
counted, a 4 KiB write still took the class's lock 0.9 times. The server's workers seal a bag per
flush but free them only when the epoch moves, which takes the other workers' next batch, so one
flush frees several bags at once and most of it overflowed the cache. Moving chunks several to a
lock fixed that: at 4 KiB, two workers, the class's lock went from 3.74M acquisitions in 5 s to
0.75M, and those finding it held from 344k to 5k.

The rest was the pool's lock: 0.71M carves in the same 5 s. **Carving ahead**: when a thread
refills the same class twice in a row and its list is empty, it carves up to half the room left
under one hold of the pool's lock, and keeps the rest. A cache of mixed sizes rarely refills one
class twice in a row and carves one at a time as before. At 4 KiB the pool's lock went from 0.71M
acquisitions to 34k; at 16 KiB from 0.55M to 0.17M (four chunks fit half of 128 KiB), with the
waits about the same, since each hold is longer.

In process, without the counters, the commit before, the cache, and carving ahead, three
alternated runs, ns per operation per thread:

| values | writes | threads | before | kept | carved ahead |
|---|---|---|---|---|---|
| 4 KiB | 90 % | 1 | 681 (639-779) | 757 (743-766) | 655 (651-682) |
| 4 KiB | 90 % | 2 | 1,378 (1,369-1,614) | 1,086 (1,002-1,316) | 1,138 (1,051-1,194) |
| 4 KiB | 90 % | 4 | 2,876 (2,461-4,220) | 1,750 (1,420-1,983) | **1,567** (1,215-1,676) |
| 4 KiB | 30 % | 4 | 956 (914-1,326) | 513 (498-544) | **483** (464-540) |
| 16 KiB | 90 % | 1 | 1,195 (1,105-1,418) | 1,144 (1,081-1,301) | 1,421 (1,160-1,487) |
| 16 KiB | 90 % | 2 | 1,746 (1,541-1,773) | 1,536 (1,468-2,105) | 2,033 (1,542-2,476) |
| 16 KiB | 90 % | 4 | 3,722 (3,657-4,000) | 2,335 (1,775-2,465) | **2,180** (1,950-2,586) |
| 4-16 KiB | 90 % | 4 | 4,651 (3,751-5,194) | 3,620 (3,084-3,673) | **3,547** (3,022-3,853) |

(Eight more alternated runs of the 16 KiB single-thread row: 1,168 (1,084-1,234) before, 1,096
(1,046-1,782) carved ahead; one thread takes the same path as before but for the lock.)

Through the server, the three builds alternated, six runs, server µs per request and thousands of
requests a second, median and range:

| values, 90 % SETs | workers | before | kept | carved ahead |
|---|---|---|---|---|
| 4 KiB | 1 | 2.29 (2.05-3.02), 425k | 2.49 (2.26-2.64), 391k | 2.45 (1.92-2.98), 400k |
| 4 KiB | 2 | 2.72 (2.35-3.10), 702k | 2.48 (2.00-3.08), 774k | 2.42 (2.30-3.44), 790k |
| 4 KiB | 4 | 3.09 (2.74-4.62), 690k | 2.44 (2.23-3.20), 849k | **2.18** (2.05-2.41), **921k** |
| 16 KiB | 1 | 6.08 (5.88-7.52), 162k | 6.60 (4.93-7.85), 149k | 6.37 (5.09-8.54), 154k |
| 16 KiB | 2 | 7.23 (5.17-8.83), 248k | 6.14 (5.30-7.56), 307k | **5.74** (5.47-6.74), **323k** |
| 16 KiB | 4 | 5.65 (4.97-6.84), 309k | 5.01 (4.85-6.64), 336k | 4.93 (4.56-5.81), 344k |
| 4-16 KiB | 1 | 4.68 (4.43-5.29), 210k | 4.62 (3.95-6.60), 214k | 4.55 (3.58-5.03), 216k |
| 4-16 KiB | 2 | 5.37 (4.77-7.35), 347k | 4.65 (4.17-4.88), 395k | 4.75 (4.42-4.94), 386k |
| 4-16 KiB | 4 | 5.07 (4.50-5.46), 359k | 4.61 (3.99-5.23), 398k | 4.47 (4.05-5.60), 405k |

(An earlier ten-run comparison of the first version gave 2.53 against 2.57 at 4 KiB on one worker
and 5.68 against 5.58 at 16 KiB, so the one-worker rows here are within this VM's spread.) With two
and four workers, CPU per request falls by 10-30 % and throughput rises by 10-33 % with one value
size, by 10-15 % with mixed ones; one worker is level. Requests of 256 B (no change in path; four
runs against the first version) were level, 1.00 against 1.02 µs. Hit ratio over TCP
(`bench/hitratio`'s client, 1M requests, `VALUE_LEN` 4,000 and 12,000, at 16 and 64 MiB, two
workers) is the same within 0.0015 for zipf, onehit and scan across the three builds, with peaks
within 1.5 MiB: for example 4,000 B zipf at 16 MiB 0.4198 / 0.4195 / 0.4200, 12,000 B scan at 64
MiB 0.6963 / 0.6963 / 0.6962.

**Tried and dropped: neighbouring lists before carving.** For mixed sizes, an empty list could
borrow from the next longer classes with chunks listed (the `LISTED` bitmap), up to 1/16 longer,
before carving. In process with 4-16 KiB values it was slower than carving ahead alone: at four
threads 3,444 (3,398-4,011) against 2,758 (2,758-2,807) without eviction, 3,348 against 3,102 at
256 MiB, three runs: a list borrowed from is soon empty too, and each try is a lock.

Not done: Dragonfly's batch free of retired large entries per class (µ4). Spilling the cache's
older half takes a class's lock once per run, which is that, and the flushes now mostly free into
the cache.

### Large frees off the workers: measured, not kept

What `MADV_DONTNEED` costs, timed around each call. In process, 1 MiB values, 90 % writes, 1,000
keys in a 256 MiB cache (evicting):

| threads | `DONTNEED` calls, µs each, share of time | `POPULATE_WRITE` share | TLB shootdowns a second |
|---|---|---|---|
| 1 | none: every freed range was reused warm | under 0.1 % | 0 |
| 2 | 3.7k, 83 µs, 5 % | 17 % | 1.3k |
| 4 | 13.1k, 90 µs, 10 % | 34 % | 12.9k |
| 1, 64 KiB-1 MiB | 9.8k, 23 µs, 7 % | 46 % | 5 |
| 4, 64 KiB-1 MiB | 25.5k, 75 µs, 16 % | 44 % | 25k |

Through the server, two workers, 256 MiB, 1 MiB values: at 90 % SETs over 400 keys (evicting)
the discards took 7.1 % of the server's CPU (108 µs a call) and the populates 4.8 %; at 50 % over
1,000 keys, 4.7 % and 3.9 %. The shootdowns, counted from the TLB line of `/proc/interrupts`, came
to 0.02-0.5 per request; at a microsecond or two each on the CPU that takes one, against 200-400
µs of server CPU per request, they are noise. The cost is the discard itself (unmapping and
freeing 256 pages), which has to be paid by some thread.

So the change was built to see what moving it buys here. A freed range that is not kept warm was
queued (bounded at 32 MiB; past it the freeing thread discarded it itself), the crawler thread
sorted the queue, merged adjacent ranges and discarded them at the top of every pass, a worker
woke it when a quarter of the bound waited, an allocation drained the queue before growing the
arena, and the budget charged the queued bytes. Alternated with the commit before, six runs, server
µs per request (all threads, the workers', the crawler's), requests a second, shootdowns per
request and peak RSS sampled 20 times a second:

| shape (256 MiB) | before | queued to the crawler |
|---|---|---|
| 1 MiB, 90 % SET, 1 worker | 418 (390-464): 417 + 2, 2,351/s, 0.022, 266 MiB | 438 (416-448): 403 + 32, 2,234/s, 0.026, 271 MiB |
| 1 MiB, 90 % SET, 2 workers | 292 (266-319): 292 + 0, 5,017/s, 0.096, 268 | 293 (287-373): 277 + 16, 5,015/s, 0.109, 274 |
| 1 MiB, 90 % SET, 4 workers | 334 (288-404): 334 + 0, 5,238/s, 0.396, 272 | 339 (311-383): 314 + 25, 5,258/s, 0.329, 274 |
| 256 KiB, 90 % SET, 2 workers | 57.3 (52.1-70.3), 28.6k/s, 0.005, 264 | 56.4 (55.0-70.3), 28.3k/s, 0.005, 268 |
| 64 KiB-1 MiB, 50 % SET, 2 workers | 224 (217-233): 223 + 0, 8,639/s, 0.488, 264 | 247 (225-265): 217 + 30, 7,623/s, 0.443, 270 |
| 1 MiB, 50 % SET, 200 keys, 2 workers | 311 (299-330), 5,290/s, 0.079, 220 | 301 (288-344): 294 + 7, 5,392/s, 0.076, 224 |

The workers' CPU per request falls by 3-8 %, the crawler's rises by as much or more, and nothing
is faster; on mixed sizes the total rises by a tenth. Merging found few neighbours (shootdowns per
request moved by -17 % to +18 %), and the peak grew by 2-6 MiB with what waited. On a machine with
a core the workers do not use, the workers would get those 3-8 % back; on this one the crawler
shares their CPUs. Not kept.

What would save work rather than move it is reusing more freed pages warm: a populate (zeroing the
pages) costs about three times the discard. With 1/16 of the large entries' bytes kept warm
instead of 1/64 (round 38's constant), four alternated runs: 1 MiB, 90 % SETs, two workers, 287
(280-294) → 240 (224-245) µs per request and shootdowns per request 0.096 → 0.009, peak 270 → 264
MiB; 64 KiB-1 MiB at 50 %, 236 → 222. It costs capacity: in single runs of 200 KB values at 256
MiB, zipf missed 0.5090 → 0.5085 and onehit 0.8116 → 0.8161, and round 38 measured 1/16 at 0.0009
of miss ratio on the Wikimedia replay against 0.0002 for 1/64. Retention by age (warm while
reused within a second or so, under the same cap) would get the bursts' share of that without
holding capacity in steady state; it needs the production replays to set, which this VM does not
have (no traces, no `memcached`), and was not built.

### What is not covered

- Every number is from a 4-vCPU VM whose load generator shares the CPUs; four workers there
  measure preemption of lock holders as much as contention, and nothing here shows how the
  per-thread cache scales past four threads.
- The per-thread bound is fixed at 1/1024 of the capacity, up to 128 KiB; a server with many more
  workers than this one keeps proportionally more idle memory, charged to its budget.
- The production-trace replays (Meta, Wikimedia, Twitter) were not rerun: they are not on this
  machine. The synthetic hit-ratio runs above use one value size each.

## Round 43: probabilistic early refresh, per write (2026-12-20)

A write can now ask for XFetch (Vattani et al., VLDB 2015): `SETXF`, `SETEX` with a window `w`.
A GET `r` ms before such an entry's deadline answers `NotFound` with probability `exp(-r / w)`,
each GET drawing for itself, so one reader refreshes a hot key before it expires while the others
still hit (docs/protocol.md, Early refresh). Two constraints were set: peak memory must not grow,
and paths that do not use it must not slow down.

### Where the window is kept

The header is 32 bytes and every bit of `when` is taken (a 40-bit deadline over a 24-bit queue
slot). The window goes in the top byte of `klen`, which held a key length of at most 64 MiB (the
frame limit) in 32 bits: keys are now limited to 16 MiB less a byte (`MAX_KEY`, refused as
`TooLarge` beyond), and every read of the length masks it. The byte is a float with 5 bits of
exponent and 3 of mantissa: windows from 1 ms to `15 × 2^28` ms (46.6 days), kept to within an
eighth below. Nothing else in the entry, the index or the queues changed: `HEADER == 32` still
holds by assertion. Through the engine and the server, a write's expiry travels as `Ttl`, one
`u64` (56 bits of TTL, a byte of window code): the run arrays and batch scratch of the write
paths keep their size.

### What a read pays

An entry without a deadline still returns before the clock is read. One with a deadline reads its
window byte (on the header line already loaded for the key compare) after the deadline test; a
window draws a random number only within 37 windows of the deadline, beyond which `-ln u` of a
53-bit draw cannot reach. The draw is a per-thread xorshift64* and the XFetch test, `#[cold]`.

The first build used `f64::ln` for the draw. That linked `libm.so.6`, and the server's resident
memory at start grew by about 300 KiB of file-backed pages (`RssFile`; `RssAnon` was the same),
which showed in every run's `VmHWM`. `ln` is now a five-term `atanh` series over the mantissa
(within 1e-6 of `f64::ln` on `1..=2^53`, tested), and the binary links what it did before.

### Measured

The 4-vCPU VM of rounds 40-42: the server on CPU 0 (one worker), `oxicache-cli bench` on CPUs
1-3, server CPU per request from `/proc/<pid>/stat`, a fresh server per run, the commit before
and this one alternated, both binaries in the same directory.

Peak RSS (`VmHWM`), median of four runs, KiB:

| load | before | after |
|---|---|---|
| idle, after start (three runs) | 3,604-3,732 | 3,668-3,724 |
| 1 GiB, no TTL, batch 1 | 24,420 | 24,372 |
| 1 GiB, 1 h TTL, batch 16 | 25,152 | 25,136 |
| 128 MiB, evicting, 3M keys of 256 B, 50 % writes | 136,386 | 136,382 |
| same, every write with a 1 s window | | 136,402 |

Server CPU per request (µs), median, interquartile range or full range:

| load | before | after |
|---|---|---|
| 1 h TTL, batch 16, reads only (prefilled), 8 runs | 1.424 (1.407-1.507) | 1.405 (1.390-1.534) |
| 1 h TTL, batch 16, writes only, 8 runs | 3.599 (3.544-3.769) | 3.565 (3.389-3.616) |
| no TTL, batch 1, 10 % writes, 8 runs | 0.583 (0.558-0.615) | 0.517 (0.510-0.752) |
| 1 h TTL, batch 16, 10 % writes, 16 runs | 2.075 (1.965-2.349) | 2.416 (2.136-2.693) |
| same, 4 earlier runs each | 1.881 (1.777-2.021) | 2.069 (1.879-2.170) |
| same, 4 runs each before that (first build) | 2.015 (1.762-2.064) | 1.968 (1.787-2.183) |

The mixed TTL load came out slower in two of three sets and faster in one, while its reads alone
and its writes alone come out level, and the in-process harness (one thread on its own CPU, 1M
keys of 64 B, `get_in` and 16-key `get_many`, 12 alternated processes) gives 212 / 103 ns before
and 210 / 100 ns after on entries with a 1 h TTL. Nothing on that path does more than the reads
and writes measured alone; the spread is this VM's, whose load generator shares the CPUs.

The window's own cost, at 10 % writes, batch 16: 2.039 µs per request with 1 h TTLs and 1 s
windows (never drawing) and 2.096 with 2 s TTLs and 1 s windows (drawing on most reads, the hit
ratio falling from 97.7 % to 83.5 % as the early misses are meant to), against 1.881-2.103 for the
same TTLs without a window.

### What is not covered

- No stampede was replayed: what the early misses save depends on how a client recomputes, and
  the bench never recomputes. The distribution of the draws is tested (`early::tests`).
- An early miss is counted as a GET miss, with no counter of its own.
- The same VM caveats as round 42: four vCPUs shared with the load, no `perf`.

## Round 44: bitmasks where the index still looped over slots (2026-12-20)

The index already compares a bucket's eight slots at once (`Bucket::matches`, four SSE2
compares to a bitmask) on every lookup. Two places still read the slots one at a time:

| where | proposal | kept |
|---|---|---|
| `Index::claim`, the slot an insert takes | find the first empty slot with one `matches(0)` | yes |
| `Index::claim`, with no empty slot | choose the oldest ghost with a running maximum, not an `Option` | yes |
| `Index::find_ptr`, a relocated entry's slot | let `matches` pick the slots with the tag, then compare whole words | no: slower |

An empty slot is a word that is 0 under `MATCH`: tags are never zero, so only an empty word has
neither tag bits nor the ghost bit, and `matches(0)` gives the empty slots with no new code. The
ghost scan after it, for a bucket with no empty slot, was first left as it was.

**Which buckets `claim` sees.** A debug build (not kept) recorded every eighth bucket handed
to `claim` through `Cache::set` (100 B values, 4 shards, one thread) after a warm-up of the same
length, and counted how many had an empty slot. It then timed both versions of `claim`, without
`forget` (the same in both), on 4,096 of those buckets in shuffled order (L2-resident). Calls with
no empty slot and no ghost are the cuckoo walk's, which reads full buckets:

| workload | empty slot | ghosts, no empty | neither | before, ns | after, ns |
|---|---|---|---|---|---|
| growing, no eviction | 88.8 % | 0 % | 11.2 % | 6.2-8.8 | 3.4-7.0 |
| full at ~20k entries, every key new | 0 % | 76.2 % | 23.8 % | 10.7-14.0 | 9.3-15.4 |
| full at ~1M entries, every key new | 0.1 % | 92.0 % | 7.9 % | 13.7-16.7 | 13.2-20.5 |
| full at ~20k, random keys from 40k | 37.0 % | 48.0 % | 14.9 % | 8.9-12.0 | 7.4-10.3 |
| full at ~20k, random keys from 200k | 3.4 % | 72.9 % | 23.6 % | 10.5-15.1 | 9.3-12.6 |
| full at ~1M, random keys from 2M | 71.6 % | 23.1 % | 5.2 % | 10.2-14.9 | 3.5-5.5 |

Ranges are of eight timings, two in each of four runs. A cache that evicts fills its free slots
with ghosts, so when every key is new, `claim` almost never finds an empty slot. There `matches(0)`
alone made no difference: the time went to the ghost scan. A key that comes back consumes its
ghost and leaves an empty slot, so caches whose keys recur, and caches still growing, have empty
slots in most buckets `claim` sees. There the mask is 2-3 times as fast.

A first, synthetic microbenchmark (random buckets with set odds of empty, ghost and live slots)
had the mask about 1 ns slower on buckets with no empty slot (10.1-13.2 before, 11.1-11.6 after at
7/8 live and 1/16 ghosts; 13.4-14.0 before, 14.0-20.3 after with only ghosts). It timed its own
SSE2 compare against zero, not `matches(0)` as committed. On the recorded buckets above, with the
committed code, that loss is not seen.

**The ghost scan.** The loop kept the oldest ghost as an `Option<(slot, age)>` and branched on
each slot's ghost bit. Four ways of doing it were timed on the same recorded buckets, alongside:
the words loaded once into an array; a ghost mask from SSE2 (each lane's low bit shifted to its
sign, `movemask_pd`) to answer a bucket with no ghost at once; and a running maximum of
`age + 1` masked to 0 for words that are not ghosts, compared with a plain `if`, which leaves
`most == 0` for a bucket with no ghost. The `+ 1` is there because an age can wrap to 0 after
2^45 evictions, and that ghost must still count. The running maximum is what made the
difference: about 7 ns for a bucket of ghosts, against 13-14. The array and the ghost mask added
nothing on top of it, so the committed loop is the running maximum after `matches(0)`, reading
the slots again. Interleaved in the same runs, two of each, ns per call:

| workload | before | `matches(0)` only | committed |
|---|---|---|---|
| growing, no eviction | 4.9-6.5 | 3.4-3.4 | 3.7-3.9 |
| full at ~20k entries, every key new | 12.3-12.7 | 9.2-9.7 | 7.2-7.3 |
| full at ~1M entries, every key new | 13.6-14.0 | 13.8-13.9 | 7.3-7.4 |
| full at ~20k, random keys from 40k | 9.0-9.1 | 9.2-9.5 | 7.6-7.8 |
| full at ~20k, random keys from 200k | 14.1-15.0 | 12.8-14.1 | 11.9-12.2 |
| full at ~1M, random keys from 2M | 9.2-10.0 | 4.0-4.2 | 5.3-5.5 |

Against the code before this round, the committed `claim` is faster on every workload. Against
`matches(0)` alone, it gives back 0.3-1.3 ns on the two workloads where most buckets have an empty
slot, in the buckets that do not. In exchange it halves the time when every key is new, which
is where a cache at capacity spends its inserts. A test compares `claim` with a compare per slot
on random buckets, with ghosts of ages 0, 1, 2, 500 and the oldest, and fails without the `+ 1`.

`find_ptr` with `matches` first: 10.3-11.5 ns against 6.0-7.8 for the plain compare of eight
words, whether the word was there or not. An exact compare of the whole word is already one
compare per slot; the mask adds the SSE2 work and a second load of each candidate.

**In process** (not kept): `Cache::set` of keys never seen before, 100 B values, 4 shards, one
thread, at capacity with about 20k entries (index cache-resident, every set evicts), median of
three timed passes of 4M sets after two dropped, best of three per process, 13 processes of each
build alternated, ns per set:

| | min | median | max |
|---|---|---|---|
| before | 130.8 | 143.8 | 159.0 |
| after | 130.3 | 134.7 | 160.6 |

The medians are 9 ns apart and the best runs the same: within this VM's spread, as were runs
with a growing cache of 4M keys and with a full cache of 1M (DRAM-resident, spread ±15 %). The
`matches(0)` alone was kept because no workload got slower, call by call or set by set. The
running maximum, added after these runs, halves `claim` in a full cache. Either way the gain is
a few ns in a set of 130 ns or more: not visible end to end on this VM.

### What is not covered

- The server end to end, and more than one thread.
- Non-x86_64 targets, where `matches` is the scalar loop: `claim` there reads each slot twice
  in a bucket with no empty slot, which is most of them in a cache whose keys are all new. Not
  measured.

## Round 45: GETDEL, and what adding an op costs the others (2026-12-20)

GETDEL (op 9) is DEL that answers with the value it removed. It was built on the paths DEL
already had: one hold of the shard's mutex per run (`Shard::getdel_many`), prefetched buckets
and entries (`Cache::getdel_many`), runs of pipelined frames (`writes`) and of batch items. The
value is not cloned: the entry is retired under the caller's epoch pin, which keeps it alive
while the answer is written, so the borrow it hands out (`EntryRef::unlinked`) takes no
reference count, as `get_in` takes none.

### Measured: instructions, not time

Wall-clock A/B runs on this VM (server on one CPU, load on three, server CPU per request)
swung ±15 % from one run to the next for the same pair of builds, more than the change could
move. The server runs on io_uring, which valgrind does not support, so the request path was
measured in process instead: a test (not kept) fed pre-encoded pipelined input to the loop
of `FramedConn::serve` (`prefetch_ahead`, `split_frame`, `writes`, `dispatch`, unchanged by
this round apart from what is measured), 64 windows of 16 frames over 20,000 resident keys of
128 B, 4 shards, and counted its instructions with callgrind: deterministic, so a difference
of one instruction per frame is real. Release build (fat LTO), 30 passes after 3 of warm-up.

The first version, GETDEL added as one more arm and one more run kind, cost the other ops
2.5-5.5 instructions a frame (GET +0.4 %, 16-key GET batch +0.7 %). The cause was not GETDEL's
code but its size: `writes` grew, so a GET called a function that pushed more registers before
it reached its op test, and `batch`, register allocation changed, spilled three more values an
item. Fixed by:

- `writes` split into an always-inlined test (an op bitmask and the next frame's op) and an
  out-of-line body: a frame that starts no run, every GET among them, no longer makes a call.
- GETDEL's code out of line (`getdel`, `getdel_run`, `batch_other`), so `dispatch` and the
  loop of `batch` compile as they did before, register for register.
- `frame_key`'s three compares a bitmask.

| Ir per frame | before GETDEL | after | |
|---|---|---|---|
| GET, pipelined | 695.4 | 653.4 | −6.0 % |
| GET miss, pipelined | 598.9 | 557.0 | −7.0 % |
| SET, pipelined runs | 1,432.9 | 1,431.7 | level |
| SET and GET alternating | 1,139.6 | 1,099.5 | −3.5 % |
| 16 SETs then 16 DELs | 1,451.2 | 1,450.2 | level |
| BATCH of 16 GETs, per item | 575.5 | 574.0 | level |
| BATCH of 16 SETs, then of 16 DELs, per item | 1,245.6 | 1,243.2 | level |
| 16 SETs then 16 GETDELs | | 1,477.5 | |
| BATCH of 16 SETs, then of 16 GETDELs, per item | | 1,270.7 | |

A GETDEL costs a DEL plus writing the value out: 55 instructions a frame more than a DEL here.
End to end (two runs of four rounds, 4 s each) the pipelined GET moved −9 % and the mix −8 %
in server CPU per request, and the rest stayed within the VM's spread.

### What is not covered

- Time. Fewer instructions are not always less time; the end-to-end runs agree in direction
  where they can tell anything apart.
- More than one thread, and the HTTP front end (which reaches `dispatch` one request at a time).

## Round 46: niches for two server-path types (2026-12-20)

Two enums carried a tag byte, padded to a word, that a niche in their own fields could hold.
Measured each on its own with callgrind instruction counts (deterministic; harnesses not
kept), release build (fat LTO), counting only the measured loop.

**`Ghost` in one `NonZeroU64`** (`table.rs`): `{ note: u8, age: u64 }` had no niche, so
`Option<Ghost>` was 24 bytes and so was `Inserted`. `Index::insert` is not inlined, and a
24-byte result comes back through memory. Packed as `age << 2 | note` (the age is at least
1, so the word is never zero): `Option<Ghost>` 8 bytes, `Inserted` 16, returned in two
registers. `Cache::set` at capacity (4 MiB, 4 shards, about 23k entries of 100 B, 14-byte
keys), 200k sets after warm-up, two runs of each build (run to run ±2-4 Ir a set):

| Ir per set | before | after | |
|---|---|---|---|
| new keys (every set evicts) | 1,624-1,626 | 1,613-1,617 | −0.6 % |
| keys cycling past capacity (ghost hits) | 1,378-1,383 | 1,369-1,370 | −0.8 % |
| replacing resident keys | 813 | 805 | −1.0 % |

**`InputBuf`'s mapping offsets as `u32`** (`uring.rs`): `Repr::Map` was four words, as long
as `Heap(BytesMut)`, so the enum needed a tag: 40 bytes. With `start` and `end` as `u32` (a
mapping is now asserted under 4 GiB; it holds one unfinished request of at most 64 MiB and
what followed it) the variant is three words and fits beside the niche of `BytesMut`'s
pointer: 32 bytes. `Io` 176 → 168, the boxed `Conn` 392 → 384 (six lines). A loop of what the
worker does with leftover input (reserve, append 300 B, read, `spare`, consume all but a
partial request), on 64 heap buffers and on 4 mapped ones:

| Ir per round | before | after | |
|---|---|---|---|
| heap buffer | 276.4 | 265.4 | −4.0 % |
| mapped buffer | 154.1 | 153.1 | −0.6 % |

The heap case gains from the cheaper variant test. A connection's input goes through
`InputBuf` only when a receive ends inside a request, so per request this is far less.

### What is not covered

- Time, end to end: on this VM the spread of server CPU per request (±15 %) is far wider
  than either change.

## Round 47: GETDEL within the output bounds, and `set_many` against one budget (2026-12-20)

Three fixes from a review of rounds 44-46, measured for what they cost the paths they touch.

- **A BATCH reply no longer goes over `MAX_RESPONSE`, so it no longer loses GETDELs.** Before,
  a batch whose replies came to more than the limit was answered `TooLarge` as a whole after its
  items had run: the keys its GETDELs took were gone with their values unseen. Now each GET and
  GETDEL value goes in only while it fits in what is left once every later item has room for
  its header; one that does not is that item's `TooLarge`, and a GETDEL refused so keeps its
  key (`Cache::getdel_many_while` asks before it removes, under the shard's lock). A run of GETs
  is written as before and checked once at its end; only a run that went over is rewound
  (`FrameWriter::point`/`rewind`) and answered again item by item, which a GET allows since it
  changes nothing.
- **A pipelined run of GETDELs stops where single frames would.** `write_run` answered up to 32
  GETDELs without looking at `MAX_OUT` (1 MiB), so large values could queue far past it, with
  their entries already out of the cache's budget. The run is now answered strictly in order
  (a shard's lock is held for keys next to each other in it, rather than for all of a run's
  keys in it), and stops before the first frame that would start with the output at `MAX_OUT`;
  the frames after it are left unread.
- **`set_many` reads the per-shard budget once.** The up-front check and each run's `prepare`
  read it separately, so a `rebalance` shrinking the shards between them could fail a run after
  earlier runs were stored, against the documented all-or-nothing.

Measured as rounds 45-46 did: a harness (not kept) feeding pipelined input through the loop of
`FramedConn::serve` (`prefetch_ahead`, `split_frame`, `writes`, `dispatch`), 64 windows of 16
frames over 20,000 resident keys of 128 B, 4 shards, 30 passes after 3 of warm-up, release
build (fat LTO), callgrind counting only the loop. A batch frame holds 16 items. Two runs of the
old build give the spread (up to ±17 Ir a frame on the pipelined write mixes, ±8 on a batch
frame).

| Ir per frame | before (two runs) | after | |
|---|---|---|---|
| GET, pipelined | 595.2 / 595.4 | 593.9 | level |
| SET, pipelined runs | 1,298.6 / 1,298.2 | 1,287.3 | −0.9 % |
| 16 SETs then 16 DELs | 1,330.0 / 1,312.9 | 1,308.3 | level |
| 16 SETs then 16 GETDELs | 1,340.2 / 1,338.4 | 1,324.0 | −1.1 % |
| BATCH of 16 GETs | 8,337.6 / 8,345.7 | 8,376.2 | +0.4 % (+2.4 Ir an item) |
| BATCH of 16 SETs, then of 16 DELs | 17,997.2 / 18,000.4 | 17,960.1 | level |
| BATCH of 16 SETs, then of 16 GETDELs | 18,416.5 / 18,412.5 | 18,111.8 | −1.7 % |
| `Cache::set_many`, runs of 32, per entry | 1,072.9 / 1,073.0 | 1,065.3 | −0.7 % |

GETDEL runs got cheaper, not dearer. Not profiled further; the likely reason is that the
in-order walk drops the bookkeeping that put shard-grouped answers back in key order, while for
random keys over 4 shards grouping saved few lock holds. The first version of the GET check summed the run's value lengths before writing
(+10 Ir an item); writing first and checking once costs +2.4.

Wall clock, the same harness run natively three times each, alternating builds: every row
within the spread of the runs (±5-15 % on this VM).

### What is not covered

- End to end through io_uring and the clients; nothing on those paths changed but what the
  harness runs.
- Batches and runs that do go over: they take the slow paths, by design rare.

## Round 48: the Rust client's builder API, and the box it costs (2026-12-21)

`Client::get` and `Client::set` now return builders (`.ex`, `.early`, `.lease`) that implement
`IntoFuture`. Stable Rust cannot name an `async fn`'s future in an associated type, so
`into_future` returns `Pin<Box<dyn Future + Send>>`: one allocation per single-key request.
Batches are unchanged.

`oxicache-cli bench --batch 1 --seconds 6`, release (fat LTO), server on CPUs 0-1, client on
2-3, 3 rounds per profile, builds alternating and swapping which goes first:

| profile | old API | builders, first cut | builders, `recover` boxed |
|---|---|---|---|
| 8 conns x 1 in flight, 90 % reads | 142k req/s | level | 141k (level) |
| 64 x 1, 90 % reads | 234k | level | 229k (level) |
| 8 x 16, 90 % reads | 864k | ~620k (−33 %) | 817k (−5 %, client CPU per request +7 %) |
| 8 x 16, 50 % writes, `--ttl 1h --early 2s` | 720k | ~610k | 730k (level) |

The first cut's boxed future was 1,848 bytes, past glibc's tcache (1,032 bytes), so every
request's allocation took malloc's slow path. Most of it was `recover` (connect, TLS handshake)
inlined into every call's state machine though it runs only on reconnect. Boxing the two
`recover` awaits in `Client::call` leaves a 784-byte future.

### What is left

The remaining ~5 % on heavily pipelined reads is that one allocation and the dynamic poll. It
goes away once `impl_trait_in_assoc_type` is stable: `Pending` becomes an
`impl Future` and the boxes in `cmd.rs` and `Cluster::send` are dropped (TODO in
`crates/client-rs/src/cmd.rs`). A hand-written future for the connected path would remove it
sooner, at the cost of a second copy of `call`'s retry logic; not done.

## Round 49: expired entries before live ones, and what the search costs (2026-12-21)

`replace()` reclaimed an expired entry only when it was at the front of the queue it picked,
so one behind a live front, or at the other queue's front, outlived live entries evicted ahead
of it (50 live then 50 expiring entries, past the deadline: 10 writes evicted 10 live entries
and reclaimed none). Before evicting a live entry the shard now clears the other queue's
expired front too, and, once a deadline may have passed, searches both queues whole. A search
runs at most once per quarter of the shard's slots in writes, and skips blocks whose deadline
bound has not passed.

Measured with `bench/ab` (added this round), this VM (4 vCPUs, Xeon), before `a13ab90` and
after `962b76c`.

### The engine's write path

`bench/engine`: one shard, 8 MiB, 16 B keys, 100 B values, 250k writes over 400k keys after
200k of warm-up; the clock moves with the writes (`Cache::advance`). Instructions are
callgrind's, the measured loop only. Wall time is min / median of 21 alternating runs pinned to
one CPU; the VM's spread is wide, so only `churn` and `mixed` are outside it.

| scenario | Ir/op before | after | | ns/op before | after | live evictions | expired |
|---|---|---|---|---|---|---|---|
| no TTLs | 1,590.9 | 1,600.2 | +0.6 % | 159.6 / 255.1 | 162.3 / 250.6 | 221k → 221k | 0 → 0 |
| all 1 h | 1,627.5 | 1,675.3 | +2.9 % | 167.5 / 254.2 | 196.3 / 260.4 | 221k → 221k | 0 → 0 |
| 1-200 ms, clock +1 ms / 100 writes | 1,444.1 | 1,558.4 | +7.9 % | 184.2 / 247.2 | 196.0 / 291.1 | 0 → 0 | 221k → 233k |
| half none, half 50 ms | 1,561.8 | 1,821.9 | +16.7 % | 212.4 / 284.0 | 264.4 / 355.9 | 109.4k → 99.8k | 112.0k → 117.7k |
| 1M overwrites of 20k resident keys | 871.9 | 883.9 | +1.4 % | 137.0 / 202.4 | 120.2 / 195.3 | – | – |
| 1M GETs | 244.4 | 244.4 | level | 50.2 / 93.6 | 48.3 / 88.1 | – | – |

The cost is the search: in `mixed`, 23 walks of the whole shard, ~7M instructions each, part
of it the reclaiming the expired entries would have cost later anyway. Searching only when the
front entry would be evicted rather than promoted changed nothing (a search already pre-empts
the eviction that set it off), and was not kept.

### Hit ratio and replay time, synthetic traces

The matrix of rounds 23-25, before and after (`bench/ab/matrix.sh`): 12 traces, 9 sizes,
1/4/16 shards, 4M requests a cell, 324 cells. These traces have no TTLs, so the policy is the
same: miss ratio B − A mean −0.00004, largest 0.0067 (`busy` at 114k items, where the index is
fullest and the hash seed moves cells most). Replay time, summed over each trace's 27 cells,
each cell's two builds run back to back on one CPU:

| trace | before | after | | trace | before | after | |
|---|---|---|---|---|---|---|---|
| zipf | 31.7 s | 31.2 s | −1.6 % | lfu | 45.6 s | 45.2 s | −0.9 % |
| onehit | 47.9 s | 46.9 s | −2.1 % | burst | 33.1 s | 33.3 s | +0.6 % |
| scan | 42.2 s | 41.0 s | −2.8 % | burst2 | 27.8 s | 27.5 s | −1.1 % |
| shift | 40.2 s | 39.9 s | −0.7 % | queue | 33.6 s | 33.7 s | +0.3 % |
| loop | 37.1 s | 38.5 s | +3.8 % | turn | 37.3 s | 35.7 s | −4.3 % |
| decay | 39.4 s | 39.2 s | −0.5 % | busy | 34.0 s | 34.3 s | +0.9 % |

All 324: 449.9 s → 446.4 s (−0.8 %). Single cells move ±15 % between runs.

### Production traces with TTLs

Until this round the trace replay dropped the TTLs Twitter's and Meta's traces record. The
in-process backends now replay them on the trace's clock (`bench/hitratio/README.md`). Meta
`mc-1`, first 10M rows (4.4 hours; 99.9 % of writes have a TTL, many of 10-60 minutes),
2M rows of warm-up, 4 shards (`bench/ab/traces.sh`):

| MiB | miss ratio before → after | byte miss ratio | byte LRU | live evictions | expired | replay |
|---|---|---|---|---|---|---|
| 16 | 0.2318 → 0.2313 | 0.1901 → 0.1896 | 0.2362 | 3.92M → 3.92M | 130k → 136k | 14.7 → 13.6 s |
| 64 | 0.1483 → 0.1477 | 0.0946 → 0.0939 | 0.1481 | 2.48M → 2.46M | 305k → 333k | 14.3 → 14.2 s |
| 256 | 0.0971 → 0.0955 | 0.0304 → 0.0290 | 0.0965 | 1.27M → 1.23M | 567k → 645k | 13.0 → 14.4 s |
| 1024 | 0.0745 → 0.0739 | 0.0124 → 0.0121 | 0.0738 | 167k → 110k | 533k → 692k | 14.5 → 14.3 s |

With `TTL=0` the two builds agree within 0.0008 at every size. Twitter's full traces could not
be fetched from this VM; the 1M-request sample of cluster 52 has TTLs of one day and more, so
nothing expires in it and both builds give the same results.

The TTL replay was removed again afterwards: trace replays ignore TTLs, as before this round, so
these numbers cannot be reproduced with the current harness.

### Through the server

`bench/ab/server.sh`: server on CPU 0, `oxicache-cli bench` on CPUs 1-3, 256 B values, 8 s,
three rounds alternating; server CPU per request, median (the three runs):

| workload | before | after | |
|---|---|---|---|
| GETs, 64 conns x 16 | 0.582 µs (0.594, 0.570, 0.582) | 0.579 µs (0.579, 0.569, 0.584) | level |
| GETs, 256 x 1 | 4.33 µs (4.61, 4.33, 4.18) | 4.50 µs (4.50, 4.53, 4.40) | level |
| 10 % SETs | 0.606 µs | 0.593 µs | level |
| 50 % SETs, evicting, no TTL | 0.631 µs | 0.631 µs | level |
| the same, every SET 2 s | 0.626 µs (0.638, 0.626, 0.622) | 0.648 µs (0.626, 0.648, 0.650) | +3.5 % |
| the same, half the SETs 2 s | 0.614 µs (0.636, 0.612, 0.614) | 0.637 µs (0.638, 0.586, 0.637) | +3.7 % |

### What is not covered

- `PURGE_RATIO` (4) was not tuned: a larger one walks less and leaves expired entries behind
  live ones for longer.
- The full Twitter traces, and Meta's KV cache traces.

## Round 50: a hot-key report, and where its hook may sit (2026-12-22)

`GET /hotkeys` names the keys with the most requests of the last minute or two (`crates/server/src/hot.rs`).
Nothing is counted per request, and `oxicache-core` is untouched: a worker counts down once per
receive it serves, and one receive in 128, at random gaps, has one of its requests' keys picked at
random and counted for all of them in a Space-Saving summary of 256 counters. The summary's mutex is
only ever tried: a sample that finds it taken is dropped.

### Where the hook sits

Callgrind, the framed session fed by hand (the io_uring loop does not run under valgrind),
instructions per receive, three runs each, which agree to 0.1 %:

| receive | before | hook at the end of `serve` | in a wrapper around it | in its caller (kept) |
|---|---|---|---|---|
| 1 GET | 814 | 833 | 847 | 837 |
| 16 GETs | 9,931 | 10,047 | 9,977 | 9,970 |
| 1 SET | 1,590 | 1,609 | 1,621 | 1,613 |
| 16 SETs | 22,470 | – | 22,520 | 22,512 |
| a BATCH of 16 GETs | 8,820 | 8,860 | 8,871 | 8,865 |

At the end of `serve` the hook cost every pipelined GET 7 instructions, though it ran once per
receive: what it needs was kept alive across the loop, which compiled differently. In `Io::feed`,
which calls `serve`, the loop is as it was, and the cost is about 22 instructions a receive (39 for
16 GETs, 45 for the batch, whose frames a sample walks), most of them the samples' share.

### Time

- In process, a receive of 1 GET, min / median of 40 alternating runs: 69.1 / 73.3 ns before,
  71.2 / 75.4 after. 2 ns, where the server spends about 5 us of CPU on an unpipelined request.
- `bench/ab/server.sh`, 9 rounds of 4 s, server CPU per request, paired median: `get-64x16`
  -2.9 %, `mix10-64x16` +1.7 %, `evict-set50` -0.7 %, `evict-ttl2s-set50` -3.7 %,
  `evict-ttlmix-set50` +1.0 %, `get-256x1` +4.7 %. Runs of one build spread over 20-50 %.
- `get-256x1` again, with a second copy of the old build as a control. 30 rounds of a server each:
  +3.0 % and +1.1 % against the two copies. Then three servers up at once, loaded in turn for 1 s,
  120 slices each: +0.5 % and +1.4 % against the copies, which differ by 0.9 % between them.
  Level, as far as this VM can tell.

### What is not covered

- More than one worker under load: the runs above pin the server to one CPU. Workers share the
  summary's mutex, for one receive in 128 each.
- HTTP requests pay the countdown twice or more (per receive and per request); not timed.

## Round 51: memory misses left in reads and writes (2026-12-22)

Profiles of the server on one CPU showed much of the time outside the kernel going to memory
misses taken one at a time. Three groups of those now overlap. Every step is a prefetch: no
answer, eviction decision or wire byte changes.

| change | why |
|---|---|
| **The rest of a value is prefetched before it is copied.** `prefetch_entries` returns the entry whose tag matched; a third pass of `Cache::prefetch` fetches its lines past the first three, by the length in its header. A batch does so 4 entries ahead of the copy (`VALUES_AHEAD`) | Round 21 dropped a length-based stage as a leftover, measured at 100 B. Round 40 then raised the copy limit to 1.5 KiB, so 256 B-1.5 KiB values were read line by line in `memmove`: 23 % of the samples on 256 B GETs |
| **A run of writes prefetches the queue slots it will empty** (`warm_run`, `Shard::warm_slots`), for all shards before the first write, under `try_lock`; and the rest of the replaced entries, whose chunks are reused next | Round 34 dropped this for a single SET, where nothing overlaps with it. In a run of 16 the misses overlap |
| **After a write that evicted, the next victim's index bucket and chunk are prefetched**, a write ahead (`warm_evictions`) | Round 17 prefetched the tails' headers only |

### Through the server

Server on CPU 0, `oxicache-cli bench` on CPUs 1-3, 3-4 s runs, builds alternating, base `ea55bbe`.
Busy CPU of the server's cores per request from `/proc/stat`, median (min-max), and the process's
user time alone. This VM moves the busy numbers by ±20 % between runs; user time is steadier.

| workload | runs | busy µs/req before | after | | user µs/req before | after | |
|---|---|---|---|---|---|---|---|
| GETs 256 B, 64 x 16 | 7 | 0.564 (0.508-0.593) | 0.499 (0.440-0.550) | −12 % | 0.201 | 0.111 | −45 % |
| GETs 1000 B, 64 x 16 | 10 | 0.638 (0.527-0.826) | 0.569 (0.492-0.713) | −11 % | 0.251 | 0.194 | −23 % |
| GETs 100 B, 64 x 16 | 8 | 0.383 (0.335-0.461) | 0.379 (0.322-0.526) | level | 0.098 | 0.100 | level |
| GETs 256 B, 256 x 1 | 10 | 3.80 (3.15-4.88) | 3.81 (2.90-5.11) | level | 0.397 | 0.269 | −32 % |
| batches of 16 GETs, 256 B | 8 | 3.40 (3.09-4.01) | 2.87 (2.65-3.61) | −15 % | 1.68 | 1.40 | −17 % |
| batches of 2048 GETs, 1000 B | 8 | 1035 (892-1240) | 1015 (834-1273) | level | 536 | 520 | level |
| batches of 2048 GETs, 100 B | 8 | 189 (155-240) | 188 (159-238) | level | 146 | 146 | level |
| 30 % SETs, 64 x 16 | 8 | 0.564 (0.494-0.653) | 0.538 (0.417-0.606) | −5 % | 0.271 | 0.201 | −26 % |
| batches of 16 overwrites, 2M keys | 7 | 8.63 (7.76-9.98) | 6.55 (5.42-7.54) | −24 % | 6.42 | 4.54 | −29 % |
| pipelined overwrites, 64 x 16 | 7 | 0.757 (0.667-0.955) | 0.737 (0.580-0.846) | −3 % | 0.481 | 0.388 | −19 % |
| batches of 16 evicting SETs, 512 MiB | 7 | 11.7 (9.7-12.8) | 7.50 (7.13-9.15) | −36 % | 9.00 | 5.70 | −37 % |
| 50 % SETs, evicting, 64 x 16 | 7 | 0.688 (0.587-0.842) | 0.661 (0.537-0.695) | −4 % | 0.395 | 0.315 | −20 % |
| the same in batches of 16, 20 s TTL | 8 | 7.15 (6.54-7.74) | 5.68 (4.83-6.56) | −21 % | 5.33 | 3.85 | −28 % |
| evicting SETs, 256 x 1 | 20 | 4.86 (3.60-5.85) | 5.01 (3.68-5.84) | +3 %, in the spread | 0.807 | 0.703 | −13 % |
| GETs 16 KiB, 32 x 4 | 8 | 5.26 (4.47-5.98) | 5.43 (4.39-5.76) | level | 0.266 | 0.282 | +6 %, in the spread |
| two workers: GETs 256 B, 64 x 16 | 8 | 0.706 (0.611-0.797) | 0.642 (0.487-0.740) | −9 % | 0.206 | 0.172 | −17 % |
| two workers: evicting batches | 8 | 16.0 (14.5-18.0) | 14.0 (10.9-17.4) | −12 % | 11.2 | 9.74 | −13 % |
| two workers: overwriting batches | 8 | 11.9 (10.4-13.3) | 8.57 (7.01-11.7) | −28 % | 8.29 | 5.98 | −28 % |

The one-worker GET rows but the 16 KiB one are the first change alone, the one-worker overwrites
the first two, the rest all three. The 1000 B (64 x 16) and 256 x 1 GET rows were taken before
the prefetch was trimmed to the lines an entry touches. Peak RSS is level. The evicting 256 x 1
row read −13 % and +8 % busy in two shorter comparisons: unpipelined, the kernel is most of the
request, and no gain in the total shows.

Latency, open loop at a fixed rate (32 connections, bursts of 16, 12 alternating runs), medians:

| load | p50 | p90 | p99 | p99.9 |
|---|---|---|---|---|
| 256 B GETs, 768k/s | 145 → 137 µs | 202 → 191 | 370 → 288 | 1,691 → 1,704 |
| 50 % SETs, evicting, 512k/s | 114 → 110 µs | 174 → 168 | 446 → 450 | 2,252 → 2,562 |

p99 and p99.9 vary several-fold between runs on either build (p99.9: 0.4-18 ms), so these say
only that nothing large got worse.

### The engine

`bench/ab/engine.sh`, 8 MiB, 11 runs: evicting writes +6 % instructions (2,802 → 2,974) and
177 / 191 → 149 / 153 ns (min / median); with a TTL of 1 h +6 % and 193 / 205 → 156 / 162;
overwrites of resident keys +0.4 % and GETs +0.1 %, times level. Evictions agree within 0.01 %.
The script then counted the warm-up of the evicting scenarios with the measured loop, so their
instruction counts here are too high to compare with later ones; the times are not affected.

In process, 100 B values, ns per write (median of each run's best): runs of 16 overwriting 3M
keys 212 → 117 (one shard), 224 → 144 (eight); runs of 16 evicting in 256 MiB 310 → 181; single
evicting writes 479 → 402.

`bench/ab/matrix.sh` at 1.5M requests a cell: B − A miss ratio mean −0.00009 over 324 cells, 22
lower and 14 higher by more than 0.0005; replay 148.3 → 131.2 s (−11.5 %, every trace faster).
Through the server the evicting 50 % mix read 46.1 → 44.3 % hits, and about as much less in
earlier comparisons. The matrix shows the policy unchanged; the timed preload, in which a faster
build writes more, is the likely reason, but that was not checked.

### Tried and dropped

| tried | result |
|---|---|
| finding the values with a second bucket match after the entry pass | user time on 100 B GETs +18 %; the entry pass returns the match instead |
| prefetching every value of a batch in `get_many` | 2048 x 1000 B: +81 % in process, +10 % through the server (2 MiB L2) |
| batches fetching 8 or 16 entries ahead instead of 4 | no clear difference up to 100 items; at 2048, +6..+14 % (1000 B) and +16 % (100 B) user time against the base |
| always fetching the last byte's line too | 2048 x 100 B: +21 % user time in one comparison; only lines the entry touches are fetched now |
| warming queue slots inside each shard's own hold | 8 shards, 3M keys: −12 % against −36 % for all shards up front |
| warming the tails after every write of a run, evicting or not | overwrites +20 % in process |
| fetching the buckets of both the first and the second entry at a tail | +14 % instructions instead of +6 %, and evicting runs 5-16 % slower |

### What is not covered

- HTTP: profiled only. Unpipelined it is mostly kernel; `Table::find`'s misses are 4 %, since
  `Session::warm` does nothing for HTTP. Finding the key there means parsing the head twice.
- Registered files would save `fget`, 1.25 % at 256 x 1: below what this VM can measure.
- More than two workers, other CPUs, and aarch64, where `prefetch_addr` does nothing and the
  passes are only overhead.

## Round 52: the memory of connections, and three ways to fit more entries that were not kept (2026-12-22)

Where the server's memory goes besides entries, and what could go without costing CPU. Base
`ea55bbe`, this VM (4 vCPUs). Three changes to the server were kept, one commit each; three to
the slab and the shard's accounting were measured and are not in.

Resident memory is `/proc`'s, the clients in another process. CPU is the server's own time
(`schedstat`), the server on CPU 0 and `oxicache-cli bench` on CPUs 1-3: both builds' servers are
up at once and loaded in turn for 1 s at a time, the order swapping, and the ratio is taken
within each pair. That cancels most of this VM's drift: single runs of one build differ by 20 %,
medians of 50-100 pairs repeat within about 1 %. Intervals are 95 % (bootstrap of the median).

### Connections

- **Vectored sends from a pool.** Each connection carried a `msghdr`, and a `Vec` of iovecs once
  it had been sent an answer in several pieces. Both now come from a pool of the worker's (64
  boxes of 1 KiB) for such a send only.
- **A trim after closes.** What closed connections held stayed in the allocator unless a later
  burst of input set a trim off. A close now schedules one, a second later.
- **TLS through rustls's unbuffered API.** `ServerConnection` copies input through a buffer of
  which an idle connection keeps 4 KiB. Records are now decrypted in the provided buffer they
  arrived in; only one that a receive ends in the middle of is copied, and that buffer is freed
  when it is empty.

Anonymous memory per connection, bytes; the burst is 64 answers of 4 KiB to each connection. Two
runs of the base and one of the final build, agreeing with two of a build that differs in the slab
alone, all within 10 B (burst: 25 B):

| | idle before | after | | after a burst, before | after |
|---|---|---|---|---|---|
| TCP, 3,000 | 1,593 | 1,389 | −13 % | 2,642 | 1,402 |
| TCP, 9,000 | 943 | 748 | −21 % | 1,987 | 752 |
| HTTP, 3,000 | 958-965 | 763 | −20 % | same as idle | same as idle |
| TLS, 3,000 | 11,985 | 8,812 | −26 % | 15,763 | 8,918 |
| TLS, 9,000 | 9,865 | 6,134 | −38 % | 12,450 | 6,170 |
| HTTPS, 3,000 | 11,340 | 8,174 | −28 % | same as idle | same as idle |

The whole server, RSS in MB, 9,000 connections:

| | idle before → after | after the burst | after all closed |
|---|---|---|---|
| TCP | 12.4 → 10.7 | 21.6 → 10.7 | 21.7 → 9.3 |
| TLS | 91.4 → 58.7 | 114.1 → 59.0 | 114.1 → 48.1 |

What closed connections leave is not all given back: up to 1,024 freed chunks of each size stay in
each thread's tcache (the `tcache_count` the README sets), which `malloc_trim` does not reach. At
3,000 connections that is everything they freed, and the trim gives nothing back.

An empty server is 3.9 MB, 0.4 MB of it anonymous: nothing was left to gain there.

| server CPU per request, µs | before | after | ratio | pairs |
|---|---|---|---|---|
| GETs of 100 B, 64 conns x 16 | 0.436 | 0.435 | −0.4 % (−0.7..+0.3) | 120 |
| 50 % SETs, evicting, 64 x 16 | 0.561 | 0.571 | +0.7 % (−0.2..+1.4) | 96 |
| TLS, GETs, 64 x 16 | 0.476 | 0.458 | −0.9 % (−1.9..+0.2) | 96 |
| TLS, 10 % SETs, 256 x 1 | 5.81 | 5.89 | −0.6 % (−2.0..+0.5) | 96 |
| TLS, 8 KiB values, 64 x 8 | 5.23 | 5.01 | −3.1 % (−4.1..−2.6) | 96 |
| 10 % SETs, 2,000 conns x 1 (*) | 5.53 | 5.20 | −2.2 % (−4.3..−0.1) | 64 |
| 8 KiB values, 64 x 8 (*) | 2.28 | 2.29 | +0.3 % (−1.0..+1.2) | 64 |

(*) Measured with the two slab changes below on top, which are not in; not repeated without them.

### More entries in the same capacity: not kept

- **No bitmap of chunk starts.** The slab keeps a bit per 16 bytes, 0.78 % of what it maps. Every
  chunk holds its class, so a span can be walked chunk by chunk over its free extents instead.
  RSS 0.5 MB lower at 64 MiB and up to 3 MB at 256 MiB, instructions per operation level. But
  over TCP at 16 MiB, Meta `mc-1`'s miss ratio rose from 0.251 to 0.254 (24 runs each, both
  orders of starting the servers), and why was not found: the budget settles lower, as the
  process's peaks come out higher. Level at 64 and 128 MiB.
- **Chunks in steps of 8 bytes** (16 since round 39). For every size: +7.1 % entries of 100 B values
  at 64 MiB, but an entry's header then crosses a cache line in three chunks of eight, and where
  16-byte steps gave whole lines the replays took a tenth longer (entries of 56 B: 64 → 56, +9 %;
  of 248 B: 256 → 248, +13 %; the hit-ratio matrix, all of that size, +10 %). Rounding to 8 only
  up to 256 B, and never to 8 short of a whole line, kept most of the gain and lost that cost:

  | value | 24 B | 50 B | 100 B | 150 B | 200 B and more |
  |---|---|---|---|---|---|
  | entries at 64 MiB | +8.4 % | +5.8 % | +4.1 % | +3.3 % | level |
  | at 256 MiB | +10.3 % | +5.3 % | +4.1 % | – | level |

  Evicting SETs were level (five sizes, 84 pairs each, −1.3..+0.3 %). But GETs of 100 B values at
  64 conns x 16 took **+3.4 %** more CPU (+2.7..+3.8, 120 pairs; the server changes alone −0.4 %),
  and Meta at 16 MiB missed more again (0.251 → 0.259 with the bitmap gone too); level at 64 and
  128 MiB. It needs the bitmap gone: with 8-byte steps that would be 1.56 % of the slab.
- **Charging slots what they take.** Each entry is charged a flat 24 bytes for its index and queue
  slots; with the index 3/4 full they take 19. Letting a shard spend the difference (but never
  double its index with it) held +7.0 % more entries of 16 B values and +2.2 % of 100 B at 64 MiB,
  nothing at 50, 200 and 1,000 B: it depends on where the index stands between two doublings. The
  matrix's miss ratio did not move (+0.00002), evicting writes took 1 % more instructions. Too
  little for a second notion of a shard's budget.

### Not tried

Six-byte queue slots (about 2 B an entry); emptying the tcaches (glibc has no call for it).

## Round 53: rate limits, and what they cost everything else (2026-12-22)

`TAKE` keeps a token bucket as GCRA's one number in the entry's deadline, so headers, the index and
the queues are as they were. This round checks that the other operations are too. Before is 9c378e7.

`bench/ab/engine.sh`, instructions per op:

| scenario | before | after | |
|---|---|---|---|
| notl | 1,682.5 | 1,682.9 | +0.0 % |
| longttl | 1,759.2 | 1,758.8 | −0.0 % |
| churn | 1,563.2 | 1,559.7 | −0.2 % |
| mixed | 1,845.9 | 1,849.8 | +0.2 % |
| resident | 883.8 | 884.0 | +0.0 % |
| gets | 248.2 | 248.1 | −0.0 % |

`tcp::dispatch` in process (a harness not kept: 1,024 keys, 256 B values, 4 shards, fat LTO), callgrind
counting only the loop, two runs of each build:

| instructions per request | before | after | |
|---|---|---|---|
| GET, hit | 295.8 | 295.8 | −0.0 % |
| GET, miss | 219.2 | 219.2 | +0.0 % |
| SET | 1,106.4 | 1,105.2 | −0.1 % |
| SETEX | 1,145.5 | 1,142.3 | −0.3 % |
| ADD, refused | 686.1 | 683.2 | −0.4 % |
| DEL, miss | 317.2 | 316.2 | −0.3 % |
| GETDEL, miss | 324.2 | 324.2 | +0.0 % |
| EXPIRE | 454.3 | 454.1 | −0.1 % |
| TTL | 317.4 | 317.0 | −0.1 % |
| LEASEGET, hit | 374.6 | 374.8 | +0.1 % |
| BATCH of 4 SETs and 12 GETs | 15,833 | 15,879 | +0.3 % |

Over sockets the machine was too noisy to say more: CPU per request, after against before, was −6 %
(95 %: −20..+16) for GETs at 256 x 1, −3 % (−10..+26) for GETs at 64 x 16 and −4 % (−12..+11) with
half SETs. The speed of `TAKE` itself was not measured.

## Round 54: the ops the look-ahead left out, and the TypeScript client (2026-12-22)

Before is 3187ad2, on a 4-vCPU VM that moves wall time and CPU per request by ±20 % between runs.
No answer, eviction decision, stored byte or wire byte changes.

### Server: every keyed op warms its lookup

The look-ahead (`prefetch_ahead`, `Session::warm`) named the keys of GETs, SETs and DELs only.
INCR, DECR, EXPIRE, PERSIST, TTL, ADD, TAKE and the leases waited out each cache miss in turn, and
in a batch they were served item by item with nothing warmed.

| change | why |
|---|---|
| `frame_key` names the key of every op that has one; the parsing of the rarer ones is out of line | their lookups overlap, pipelined and across connections |
| `batch_other` takes up to 16 such items at once, warms them, then serves them in order under one epoch pin | the same inside a batch |
| `Cache::prefetch` takes a second mask, `rewrites`: the queue slots of those entries are fetched too (`Shard::warm_slots`, as `set_many` does) | an INCR replaces its entry in the slot it has, which is anywhere in the queue: 23 % of the server's samples were that one miss (`mark_dead`), with the shard's mutex held. The keys alone gave pipelined INCRs 2 % |
| across connections, lone SETs, DELs and GETDELs warm that slot as well | they have no run to overlap with, but other connections' requests |
| `drive_dirty` keeps its list between batches of completions | it was allocated anew for each |

Server on CPU 0, a load generator (not kept) on CPUs 1-3, 2M keys with values of a byte, 0.5 s
slices, builds alternating, medians of 5. Busy CPU of the server's core per operation:

| op | 64 connections x 16 | | batches of 16, 16 connections | |
|---|---|---|---|---|
| INCR | 1.150 → 0.740 µs | −36 % | 1.262 → 0.914 µs | −28 % |
| EXPIRE | 0.765 → 0.624 | −18 % | 0.956 → 0.709 | −26 % |
| TTL | 0.710 → 0.573 | −19 % | 0.986 → 0.649 | −34 % |
| ADD, refused | 0.699 → 0.583 | −17 % | 0.904 → 0.703 | −22 % |
| LEASEGET, hit | 0.652 → 0.551 | −15 % | 0.842 → 0.706 | −16 % |
| TAKE, one bucket | 0.986 → 0.725 | −26 % | not allowed | |

In process (`FramedConn::serve` fed encoded input, 1M keys, 4 shards; a harness not kept), ns per
operation, best of 12:

| shape | INCR before | after |
|---|---|---|
| 16 pipelined | 661 | 189 |
| 16 connections x 1 | 686 | 175 |
| a batch of 16 | 617 | 202 |

One request at a time from 255 connections, INCR read −16 % and EXPIRE −11 %, both within this VM's
spread: most of such a request is the kernel.

What it costs the others, in the same harness, 256 B values (instructions from callgrind, times as
the best of 18-30 runs):

| | instructions before | after | | ns before | after |
|---|---|---|---|---|---|
| GET, 16 pipelined | 703.5 | 709.2 | +0.8 % | 107.4 | 100.9 |
| GET, 16 connections x 1 | 869.4 | 887.0 | +2.0 % | 118.9 | 114.3 |
| GET, a batch of 16 | 608.1 | 607.0 | −0.2 % | 124.8 | 115.8 |
| 10 % SETs, 16 pipelined | 790.1 | 795.8 | +0.7 % | 146.5 | 147.4 |
| SET, 16 pipelined | 1,648.7 | 1,657.3 | +0.5 % | 285.0 | 289.0 |
| SET, 16 connections x 1 | 1,638.7 | 1,729.5 | +5.5 % | 439.6 | 418.0 |

The batch of GETs was counted on a build one step older, whose batch code is the same. The times
are level but for the last row, whose extra instructions are the fetches. `bench/engine` agrees
within 0.2 % in all six scenarios, and `bench/hitratio check` is unchanged. Peak RSS with 256 MiB
after a mix of these ops: 198.1 → 197.6 MiB.

### TypeScript client

| change | why |
|---|---|
| strings over 16 bytes that start with an ASCII byte are decoded by `TextDecoder` | round 19's open item: the library's loop was the largest part of a read |
| a cluster of one server sends a batch as it is | every item's key was looked up and its bytes grouped, for the one server there is |
| a call whose server is connected does not wait for a promise to say so | one microtask a call: about 5 % on Node, level on Bun |
| answers without a body share one empty array | two views were made for each SET's answer |

8 connections x 16 calls in flight, one server; 128-character strings and small objects (seven
fields, 154 bytes), medians of 5 alternating runs:

| shape | Node 22.24 | | Bun 1.4.5 | |
|---|---|---|---|---|
| GET, string | 147k → 188k/s | +28 % | 114k → 182k/s | +60 % |
| 16-key batch, strings | 21.4k → 59.3k | +177 % | 11.6k → 38.8k | +234 % |
| SET, string | 163k → 188k | +15 % | 166k → 206k | +25 % |
| GET, object | 138k → 151k | +9 % | 101k → 128k | +27 % |
| 16-key batch, objects | 18.7k → 25.2k | +34 % | 9.7k → 16.4k | +69 % |
| SET, object | 147k → 165k | +13 % | 170k → 179k | +5 % |

One string through `decodeValue`, ns:

| string | Node | Bun |
|---|---|---|
| ASCII, 24 bytes | 247 → 182 | 472 → 222 |
| ASCII, 64 bytes | 471 → 190 | 1,180 → 235 |
| ASCII, 180 bytes | 1,290 → 187 | 2,037 → 234 |
| French, 45 bytes | 359 → 299 | 699 → 232 |
| Cyrillic, any length (the loop, as before) | level | level |
| a Latin letter, then Cyrillic, 25 bytes | 196 → 223 | 335 → 205 |

`TextDecoder` differs from the loop in two ways, both handled and tested: it drops a leading byte
order mark unless told not to (`ignoreBOM`), and it turns a lone surrogate, which the library
writes in short strings and reads back, into U+FFFD. A result with a U+FFFD in it is decoded again
by the loop. Node's decoder is slower than the loop on text outside Latin-1, hence the look at the
first byte; Bun's is faster there too, and gives that up.

### Tried and dropped

| tried | result |
|---|---|
| profile-guided optimisation of the server (`llvm-profdata` is to be had now), trained on GETs, SETs, INCRs and TTLs in three shapes | user time −3..−33 %, but all CPU per request −4..+4 %, in the spread: the kernel is most of it. Not worth a release build in two stages with a training run |
| `Buffer.prototype.utf8Slice` for strings | 30 ns a string faster than `TextDecoder` on Node, but undocumented, and Node's and Bun's alone |
| copying short bodies and writing short ASCII keys in a JavaScript loop | within 30 ns either way, by runtime and length |

### What is not covered

- HTTP requests still warm nothing across connections (round 51).
- The Rust client was profiled only: no function of its own is above 8 % of its CPU.
- A batch over several servers is split as before, about 15 % of the TypeScript client's CPU there.
- Decoding objects is now mostly the library's own `doDecodeSync`.
- Two workers contending for a shard, and aarch64, where `prefetch_addr` does nothing.

## Round 55: what other drivers do on their sockets (2026-12-23)

The published source of the Rust and Node drivers for Postgres, Redis, Kafka and others was read for
how each one uses its socket, and what the clients here did not do already was measured. Two changes
to the TypeScript client came of it, and none to the Rust client.

Before is 7af5488, on a 4-vCPU VM: server on CPUs 0-1, client on 2-3, runs of 1 s, builds
alternating, medians. Single runs of one build differ by up to 2x here, so rows of a few percent say
nothing. No wire byte changes.

### Read

| idea | where | here |
|---|---|---|
| give way once before a small flush | scylla 1.10 (`WriteCoalescingDelay`) | had it, round 11 |
| short bodies copied into one buffer, long ones by `writev` | async-nats 0.53 | had it, round 13 |
| one task per connection for both directions | tokio-postgres 0.7, redis 1.8, async-nats, rustis 0.27 | tried, below |
| requests taken from the queue many at a time | async-nats (`poll_recv_many`) | tried, below |
| reply slots per connection instead of a oneshot per request | scylla (`StreamSlots`) | not tried |
| flush in `process.nextTick` | postgres 4.3 | **taken** |
| answers parsed as views of the socket's chunk | pg-protocol 1.16 | **taken** |
| `onread`: one read buffer used again and again | postgres 4.3 | tried, below |
| short ASCII strings by `String.fromCharCode`, `utf8Slice` | mysql2 3.27 | tried in round 54 |
| `cork` around the writes of a tick | @redis/client 6.4, undici 8.14 | frames are joined into one write already |

### TypeScript client

| change | why |
|---|---|
| the flush runs in `process.nextTick`, not in a microtask | a microtask runs between those of the callers, so callers that come to their next call by a different number of awaits each got a write of their own. `nextTick` runs once no microtask is left |
| the body of an answer whole in one chunk is a view of the chunk, not a copy | two typed arrays and an allocation less per answer |
| a binary value is copied out when it is decoded | it was a view of the answer's body, and would now keep the whole chunk. In a batch it kept the whole answer before |

8 connections x 16 calls in flight, 128-character strings, objects of seven fields, medians of 5
(Node's SETs and 16 KiB GETs: of 8). In "uneven" every caller awaits up to three more times between
its calls; its writes per call went from 0.250 to 0.062, one for all 16:

| shape | Node 22.24 | | CPU | Bun 1.4.5 | | CPU |
|---|---|---|---|---|---|---|
| GET, string | 124k → 173k/s | +40 % | −32 % | 142k → 177k/s | +25 % | −19 % |
| GET, string, uneven | 81k → 148k | +82 % | −46 % | 91k → 142k | +56 % | −35 % |
| GET, object | 128k → 148k | +16 % | −15 % | 91k → 135k | +49 % | −24 % |
| SET, string | 104k → 117k | +13 % | −12 % | 151k → 153k | level | −6 % |
| 16-key batch, strings | 24.5k → 29.6k | +21 % | −18 % | 23.3k → 27.8k | +19 % | −17 % |
| GET, 16 KiB string | 27.0k → 28.5k | +6 % | −7 % | 25.3k → 46.4k | +83 % | −43 % |

### Tried and dropped

| tried | result |
|---|---|
| TypeScript: `onread` with a 64 KiB buffer per connection, or one for all | Node: GETs of 16 KiB −12..−22 % CPU, but GETs of 128 B +14..+22 %. Bun: nothing that repeated. It also rules out the views above, since the buffer is written again |
| Rust: one task for both directions of a connection | 20 pairs, median of the ratios: 8 x 16 +8 % req/s, 64 x 1 +16 %, **1 x 256 −24 %**. One connection then has one thread, and a cluster has one connection per server for all its callers. Worth another look if it ever has several |
| Rust: `wake_by_ref` in place of `yield_now` before a small flush, which tokio holds back until the worker has polled its driver | +20 % in runs of 4, gone in runs of 20-22: 8 x 16, 64 x 1 and batches level, 1 x 256 −9 %, with twice the `sendto` per request (0.006 → 0.013) |
| Rust: `recv_many` on top of that | level with it in 10 runs |

### What is not covered

- A real network: all of this is loopback, where a write saved is worth less than across a NIC.
- TLS was tested, not timed.

## Round 56: what pogocache and pelikan do, and snapshots within the capacity (2026-12-23)

Pogocache (C, one cache in a library, a server around it) and pelikan's segcache (Rust, segments
by TTL) were read for what this engine and server lack. Before is 7af5488, on a 4-vCPU VM that
moves wall time by ±20 % between runs. Each item was measured alone, in one process with a renamed
copy of the engine before it where that was possible, builds alternating; those harnesses were not
kept. Instructions are callgrind's over `bench/engine`.

| from | here | kept |
|---|---|---|
| segcache loads a bucket into vectors whole | the index compared eight slots with SSE2, but loaded them one by one and shuffled them together | yes |
| segcache changes a numeric item where it is | INCR, DECR and TAKE made an entry for each new number, and retired the old | yes |
| pogocache writes LZ4 blocks to its save file | snapshots were as large as the entries | yes, on a disk |
| pogocache listens on a Unix socket | TCP only | yes |
| pogocache packs keys to 6 bits a character | keys are kept as they are | no |
| pogocache has many times more shards than threads | one shard per CPU | no |
| segcache reads a clock that something else keeps | a hit on an entry with a TTL reads the coarse clock | no |

### A bucket in four loads

`Bucket::matches` loads the 64 bytes with four `movdqa`, through `asm!`: a vector load of atomics
has no other spelling, and each half of an aligned one is a load of its own. Elsewhere, and under
Miri, the loop stays. `matches` alone, medians of 51, ns:

| bucket in | before | after |
|---|---|---|
| L1 | 3.93 | 3.30 |
| L2 | 4.54 | 4.02 |
| DRAM | 32.8 | 22.6 |
| L1, a slot of it stored just before | 4.09 | 5.99 |

From DRAM more misses overlap, as fewer instructions stand between them. The last row is the
price: a 16-byte load cannot be forwarded from an 8-byte store and waits for it. Instructions per
operation: gets −10.5 %, notl −5.8 %, longttl −5.6 %, churn −6.0 %, mixed −5.4 %, resident −1.3 %.
The scenarios' times moved by less than the spread.

### Numbers changed in place

The first INCR of a key makes an entry with the number in an aligned word after the key; later
ones store to that word under the shard's lock. Readers, which take none, load it and encode it as
MessagePack, so they see one number or the other. A bucket's deadline and what it was rounded up
by are changed the same way. Nothing differs on the wire or in a snapshot. Medians of 21, ns,
against main (c24e6e1), the rest of this round included:

| | before | after | |
|---|---|---|---|
| INCR, one key | 91 | 35 | −62 % |
| INCR, 1k keys | 90 | 36 | −60 % |
| INCR, 1M keys | 542 | 267 | −51 % |
| TAKE, one key | 162 | 116 | −28 % |
| TAKE, 1k keys | 168 | 119 | −29 % |
| TAKE, 1M keys | 670 | 441 | −34 % |
| TAKE of four buckets | 566 | 311 | −45 % |
| GET of a counter | 48 | 55 | +14 % |
| GET of anything else | 57.7 | 55.3 | in the spread |

It costs no memory. The word is 1, 2, 4 or 8 bytes wide: the widest that fits in the smallest chunk
with room for the number, and never in a larger chunk than the MessagePack would take. The entry is
replaced, as every one was before, when a number outgrows its word or its MessagePack would take a
smaller chunk. From 0 up a word always fits; a number below 0 whose chunk has no room for 8 aligned
bytes is an ordinary value, and as slow as before. Mean chunk with keys of 8-71 bytes, bytes:

| number | before | after |
|---|---|---|
| 5, or −5 | 80 | 80 |
| 200 | 81 | 80 |
| 20 000 | 82 | 81 |
| −20 000 | 82 | 82 |
| 3 billion | 84 | 83 |
| 2^40 | 88 | 87 |
| a bucket | 83 | 80.7 |

A word of 8 bytes for every number, tried first, took up to 7 bytes more.

### Snapshots: compressed, and within the capacity

A chunk of the file is LZ4-compressed if that saves an eighth; after one that does not, seven are
written as they are. LZ4 on 300-byte JSON values takes them to 44 %, at 0.5-0.8 GB/s a thread, and
back at 3-5 GB/s.

Memory was the second half. Saving and loading are held to the capacity and a few MiB, with the
file counted when it is on tmpfs. They were not before this round: what was over, and what is done
about each:

| over | now |
|---|---|
| the indexes doubled with the cache almost full, old and new table in memory at once | the file tells the number of entries, and each index is made at the size it comes to |
| 1 MiB of buffer per thread, twice that with compression | chunks of 256 KiB; the load asks the kernel to read ahead, or they cost 15-20 % of its time on a disk |
| a page two chunks share is never punched out of a tmpfs file | chunks start on a page |
| on tmpfs a slab unit is in memory twice while it is written | two threads save there |
| sorting the queues takes up to 4 MiB a thread | two threads |
| freed buffers stayed with the allocator | `heap::trim` after the read and at the end |

MiB over the capacity at the peak, with the 8 threads of a larger machine; before → after:

| values | tmpfs, 256 MiB: save | load | disk, 1 GiB: load |
|---|---|---|---|
| 9 B | −11 → −11 | +32 → −4 | +85 → −43 |
| 300 B | 0 → 0 | +16 → +6 | +19 → +5 |
| 3 KB | +11 → +5 | +15 → +6 | +21 → +13 |
| 150 KB | +1 → 0 | +9 → +1 | +8 → +1 |

Values of 3 KB take 4 MiB over the capacity at 256 MiB, and 9 at 1 GiB, before anything is saved:
their chunks fit them badly. This is the engine alone; the server's crawler lowers the budget by
that. The worst seen was 20 KB values, +8 on a save, 4 of them there before it.
`tests/snapshot_memory.rs` now holds saves and loads of five sizes to 8 MiB over, and the engine
before this round fails it.

Time, 4 CPUs, seconds, 300-byte values:

| | file | save | load |
|---|---|---|---|
| JSON, 250 MB/s disk (simulated), 512 MiB | 420 → 184 MB | 1.93 → 0.88 | 1.81 → 1.04 |
| JSON, this VM's disk, about 1 GB/s, 768 MiB | −56 % | 0.50 → 0.54 | 0.77 → 0.66 |
| random bytes, this VM's disk, 768 MiB | the same | 0.49 → 0.55 | 0.75 → 0.80 |
| JSON, tmpfs, 1 GiB | the same | 0.41 → 0.39 | 0.95 → 0.91 |

On tmpfs nothing is compressed: two threads took 1.1 s instead of 0.4 for it, and it frees no
memory that counts.

### A Unix socket

`--unix-socket PATH` serves the framed protocol to clients on the same machine. GETs of 100k keys
(20k of 16 KB), the server on CPU 0, the load on CPUs 1-3, medians of 4 alternating runs:

| connections x pipelined | value | requests/s, TCP → Unix | | CPU per request | |
|---|---|---|---|---|---|
| 1 x 1 | 100 B | 29.6k → 35.2k | +19 % | 15.9 → 11.6 µs | −27 % |
| 64 x 1 | 100 B | 132k → 175k | +33 % | 7.60 → 5.68 | −25 % |
| 64 x 16 | 100 B | 1.67M → 2.30M | +37 % | 0.60 → 0.43 | −27 % |
| 64 x 1 | 4 KB | 120k → 142k | +18 % | 8.20 → 6.91 | −16 % |
| 16 x 4 | 16 KB | 178k → 173k | −3 % | 5.60 → 5.77 | +3 % |

There is no `TCP_DEFER_ACCEPT` for it, so a silent peer holds a slot until its AUTH deadline.

### Tried and dropped

| tried | result |
|---|---|
| keys packed to 6 bits, as an upper bound: Twitter traces (1M requests) replayed with keys of the packed length, no time charged for packing | every key packed: miss ratio −0.6 points in one cell of twelve, at most −0.3 in the rest. Pogocache's alphabet leaves out `Q`, `Z` and `z`, and packs no key of three of the four traces (their keys are anonymised, so real ones may do better) |
| 16 shards for 4 CPUs | four threads that do nothing but SET: 1.7 → 3.6 Mops/s, for up to 0.2 points of miss ratio (64 shards: 4.6, and 1.0). Through the server it is gone: pipelined batches of SETs 3.28M → 3.38M/s, in the spread, single SETs level, with more user CPU. An entry must also fit in a shard's share. `Cache::new` takes any number |
| the clock read once a wake, as an upper bound: a clock that costs nothing | 32.4 → 29.5 ns for a hit in L2, level at 1M keys; half a percent of a pipelined request at most |

### What is not covered

- The TypeScript client cannot connect to a Unix socket.
- The vector load is x86-64's; aarch64 keeps the loop, as it could not be measured here.
- More shards on a machine with more CPUs than four, where writers meet more often.
- Memory at 8 threads was measured on 4 CPUs.

## Round 57: where the others are loose, and where oxicache is (2026-12-23)

`bench/compare` runs oxicache against memcached 1.6.47, Valkey 9.2.2, Pogocache 1.3.2 and Pelikan's
Segcache server (`cb2b7c0`); its README has the tables of throughput and hit ratio. This is what
those tables do not say by themselves: what each server does with its memory limit, its clocks and
its writes, found while getting them to run alike. 4-vCPU VM, 4 threads each. Nothing in oxicache
was changed.

### The memory limit

Peak resident memory, MiB. `evicting` is 4M keys of 256 B, 30 % SETs at full speed; Wikimedia's
trace has values of 27 KB:

| | limit | oxicache | memcached | Valkey LRU | Pogocache | Pelikan |
|---|---|---|---|---|---|---|
| `evicting` | 256 | 261 | 266 | 357 | **608** | **676** |
| Wikimedia text-0 | 512 | 524 | 523 | 762 | 803 | 936 |
| Wikimedia text-0 | 1024 | 1034 | 1036 | 1263 | 1393 | 1448 |

- **Pogocache** compares its memory with the limit once a second, and evicts one entry for each it
  adds while the last look was over. What it stores in a second that began under the limit, it
  keeps. Its 29 % of GETs that hit in `evicting`, against 18 to 20 % for the rest, are those of a
  larger cache. On Wikimedia its writes were even held back (`bench/hitratio/src/pace.rs`).
- **Pelikan**'s limit is for its segments. Some 450 MiB of buffers for sessions come on top at 4
  threads, and so does the hash table, whose size is fixed at start and set by hand.
- **Valkey**'s is for what it allocates, not for what is resident.

### Expiry

How long a key could be read after a SET with a TTL, seconds, lowest and highest of 20 set at
different moments of a second:

| TTL | oxicache | Valkey | Pogocache | memcached | Pelikan |
|---|---|---|---|---|---|
| 1 s | 1.00–1.06 | 1.00–1.01 | 1.00–1.01 | 0.10–1.00 | **0.00–0.24** |
| 2 s | 2.00–2.03 | 2.00–2.01 | 2.00–2.01 | 1.10–1.99 | **0.00–0.24** |
| 5 s | 4.99–5.05 | 5.00–5.01 | 5.00 | 4.10–5.00 | **0.00–0.24** |
| 10 s | 9.99–10.02 | 10.00 | 10.00–10.01 | 9.10–10.00 | 5.70–8.24 |
| 20 s | 19.98–20.00 | 20.00–20.01 | 20.00 | 19.11–20.01 | 13.69–16.24 |

- **Pelikan** keeps a TTL as one of 1024 buckets, rounded down: they are 8 s wide up to 2048 s, 128 s
  up to 9 hours, and wider after that. A key with a TTL below 8 s is as good as not
  stored.
- **memcached** counts whole seconds, so an entry goes up to a second early.
- oxicache was asked over HTTP here, which is part of its spread.

### Eviction

- **Valkey**'s LRU knows when a key was last used to the second, and its LFU forgets by the minute.
  That is eviction only: its TTLs are exact. At full speed its LRU missed 25.4 % of `shift`, and
  24.9 % at 25,000 requests/s.
- **Pelikan** refuses a SET (`SERVER_ERROR`) when its eviction finds no segment to free: 190,000 to
  480,000 in 5M requests on a trace of 60-byte objects. A client that takes a SET for done is wrong.

### On the wire

- **Pelikan** never sets `TCP_NODELAY`, and has no setting for it: a pipeline waits 40 ms at a time for
  the client's delayed ACK. `bench/compare` patches that.
- **Pogocache** answers `STORED` to a `noreply` SET. A client that reads no answer, as it should not,
  takes that one for the next request's.
- **Valkey** keeps a CPU busy when it has little to do. At 40,000 requests/s it took 43 µs of CPU a
  request, the others 18 to 19.

### oxicache

- **Hits are lost at full speed.** On `scan` at 32 MiB it hits 47.8 % at 40,000 requests/s and 44.2 % at
  the 130,000 to 144,000 one connection can ask for (means of 3 and 4 runs, which spread by 0.2 and
  2 points). `zipf` and `shift` do not change. `rebalance` runs on a clock as well, every 250 ms, and
  holds back room for what the peak since the last call was over; that this is the cause was not shown.
- **Requests under way take from the entries**, as the capacity is for the process. `evicting`, 5 s,
  one run each:

  | connections | oxicache hits | peak MiB | memcached hits | peak | Pogocache hits | peak |
  |---|---|---|---|---|---|---|
  | 64 | 20.0 % | 263 | 17.5 % | 266 | 31.2 % | 666 |
  | 1024 | 19.3 % | 265 | 17.5 % | 266 | 30.9 % | 680 |
  | 3000 | 19.1 % | 261 | 17.5 % | 266 | 31.6 % | 692 |

- **The 99th percentile of single GETs at full load was the worst of the five:** 6.2 ms, against 4.6 to
  5.6. The median was the lowest, and at 40,000 requests/s it is level with the best.
- **It keeps less of a set read in a cycle that does not fit** (`loop`, `turn`) than the better of
  Pelikan's two policies, by 18 and 10 points, and memcached hits more often on two Meta traces.

### What the published hit ratios are kind to

- The replays run at 40,000 requests/s for the sake of Valkey's clock. That spares oxicache the loss on
  `scan` above, and one connection asks for everything, so it never pays for many.
- Pogocache's writes are held back so that it stays near its limit. Where it does so by itself, that
  costs it hits: 0.2 to 0.6 points on `zipf` and `shift`, where without it Pogocache peaks at 33 to
  34 MiB of 32 and oxicache at 37 to 38. On `scan` it is 1 point, for 51 MiB in place of 46. Its rank
  in none of the three would change.

### What is not covered

- The other traces at full speed, and Pogocache's without its writes held back.
- Many connections with large values under way.
- Expiry under load, and how soon the memory of what expired is used again.

## An index that shrinks (2026-12-23)

The index only ever grew. A cache full of small values that went on with large ones kept the index of the
small ones for good, and `rebalance`, which takes what is resident outside the slab off the entries'
budget, held that at its floor of half the capacity: the large ones got half of the cache, and at small
sizes the process stayed over its capacity all the same. Now a table with room for sixteen times its
entries is replaced by one with room for twice as many, by the steps it grows in, on the crawler's thread.
Only a table that empties that far is touched, so no path of a request changes.

But to no less than an eighth of its size at a time. An emptied table that went to the smallest at once was
outgrown by the next 448 inserts, and the one after them had all that was left of the old table to move with
the shard locked. 20 million 8-byte values set in 4 shards and deleted, then 200,000 set again with no
crawler, three runs each: the longest set took 16 to 21 ms, one such in each shard, and 0.6 to 2.6 ms since.

8-byte values until the cache is full, then 20 KB ones from four connections at full speed for 12 to 14 s,
one run each:

| capacity | | peak MiB | at the end: resident | charged to entries |
|---|---|---|---|---|
| 128 MiB | before | 255 | 129-145 | 64 |
| | after | 251 | 126-140 | 78-89 |
| 512 MiB | before | 762 | 521 | 383 |
| | after | 810 | 535 | 472 |

The peak is as it was: the large values come faster than the memory of the small ones can go, and the
index can shrink only once most of those are gone. At 1 GiB it was 1,382 MiB, and the process was back
within its capacity after six seconds.

## Round 58: the same misses in databases, switches and compilers (2026-12-23)

Earlier rounds compared oxicache with other caches. This one looked for its inner loops in
programs with another purpose: hash joins, packet forwarding, garbage collectors, page reclaim,
branch predictors, biased locks. Base `66a5c09`, 4-vCPU VM (Sapphire or Emerald Rapids at 2.1 GHz,
2 MiB L2, 260 MiB L3 shared with others, Linux 6.18), no PMU. Single-threaded times are from
`bench/ab/pairs.py`, the server's from `bench/ab/serve.py`; both give the median of paired slices
and its 95 % interval, and one that crosses 0 shows no difference.

### Result

The whole round against the base. The engine, ns per operation, 6 restarts:

| scenario | before | after | | 95 % |
|---|---|---|---|---|
| `biggets`, one GET at a time, 2M keys | 165 | 122 | −26.2 % | −26.9 to −25.7 |
| `bigwarm`, GETs as the server warms them | 80 | 63 | −20.8 % | −22.1 to −19.9 |
| `bigmany`, batches | 63 | 56 | −9.9 % | −10.3 to −9.1 |
| `bigmiss`, GETs of keys that are not there | 38 | 35 | −7.9 % | −9.7 to −6.2 |
| `gets`, 8 MiB | 62 | 54 | −12.1 % | −16.6 to −7.7 |
| `varied`, 10 % SETs, lengths that vary | 149 | 103 | −30.9 % | −31.6 to −29.9 |
| `bigsets`, overwrites, 2M keys | 477 | 306 | −35.8 % | −36.1 to −35.5 |
| `bigevict`, evicting SETs, 256 MiB | 414 | 306 | −25.8 % | −26.4 to −25.3 |
| `notl`, evicting SETs, 8 MiB | 195 | 145 | −26.3 % | −26.8 to −25.7 |
| `resident`, overwrites, 8 MiB | 157 | 116 | −24.7 % | −26.3 to −23.3 |

Hours earlier, with a busier machine around it and all but the last of the memory work in, single GETs
took 329 and 198 ns, −39.6 %: the more a miss costs, the more is saved.

The server saturated, 5 restarts:

| workload | workers | CPU per request | requests/s | p99 | peak RSS, MiB |
|---|---|---|---|---|---|
| 50 % SETs, evicting, 64 x 16 | 1 | −4.9 % (−11.5 to −0.9) | +4.5 % (−0.1 to +12.7) | −4.2 % (−13.4 to +2.8) | 69 → 69 |
| | 2 | −11.2 % (−13.3 to −9.6) | +12.3 % (+10.8 to +15.2) | −10.7 % (−15.2 to −1.2) | 70 → 70 |
| SETs, 64 x 16 | 1 | −5.6 % (−11.9 to −1.4) | +5.3 % (+0.8 to +12.8) | −2.9 % (−14.1 to +3.0) | 131 → 131 |
| | 2 | −8.8 % (−10.3 to −7.0) | +8.0 % (+5.8 to +10.3) | −9.4 % (−14.8 to −3.1) | 141 → 138 |
| GETs, 64 x 16 | 1 | −2.8 % (−8.3 to −1.2) | +3.2 % (+1.4 to +8.9) | −6.9 % (−10.4 to −0.5) | 129 → 129 |
| | 2 | −6.0 % (−10.6 to −1.0) | +4.1 % (−0.1 to +11.6) | +17.4 % (−5.2 to +169.4) | 129 → 129 |
| 10 % SETs, 256 x 1 | 1 | −2.7 % (−7.8 to +5.5) | +2.0 % (−4.9 to +8.9) | −6.6 % (−14.7 to +11.3) | 129 → 129 |
| | 2 | +0.2 % (−2.6 to +3.8) | +2.0 % (−6.8 to +9.5) | +0.6 % (−0.9 to +2.8) | 132 → 132 |

The p99 of GETs with two workers is the load generator's: it ran three threads on the two CPUs left, and
one that waits for a CPU answers a slice of the scheduler late, 4 ms. Against main that gave 2.1 and
4.1 ms; with a thread for each CPU, as `serve.py` now starts them, 268 and 271 µs (−2.0 to +5.6 %). At
a fixed rate (100,000 a second and worker, 56 pairs) no difference was shown in p50, p99 or p99.9.

Over loopback the kernel is most of a GET, so what the engine saves hardly shows there.

Main moved on during the round (#78 to #81 and #83), so the end was measured against it too (`139b121`).
The engine, time per operation, in 30 scenarios, all of them faster: `bigevict` −26.0 %, `evictbatch`
−20.1, `evictpipe` −11.6, `notl` −28.4, `resident` −26.9, `gets` −14.0, `biggets` −24 to −38, `bigwarm` −20.1,
`bigmany` −7.9, `bigmiss` −8.3, `bigsets` −34.9, `varied` −28.5, `drift` −18.8, values of 512 bytes to
16 KiB −31.5 to −9.8, a lone eviction −10 to −38 (below). CPU per request of the server, 6 to 10 restarts:

| workload | 1 worker | 2 workers |
|---|---|---|
| SETs, 64 x 16 | −9.9 % (−14.9 to −4.8) | −11.1 % (−12.9 to −9.8) |
| 50 % SETs, evicting, 64 x 16 | −7.8 % (−11.3 to −3.9) | −11.8 % (−13.9 to −8.5) |
| 10 % SETs, 64 x 16 | −4.6 % (−9.1 to +0.2) | |
| GETs, 64 x 16 | −1.9 % (−5.7 to +4.2) | −4.0 % (−10.9 to +1.4) |
| GETs, 1 x 1 | −4.5 % (−8.4 to −2.4) | |
| GETs, 16 x 1 | −4.4 % (−6.0 to −2.2) | −4.2 % (−11.2 to +6.4) |
| GETs, 256 x 1 | +1.2 % (−4.4 to +4.8) | |
| 10 % SETs, 256 x 1 | −0.4 % (−6.5 to +3.4) | −1.2 % (−4.4 to +2.8) |
| 50 % SETs, evicting, 256 x 1 | −0.2 % (−4.2 to +3.5) | |
| GETs of 4 KiB, 64 x 4 | −1.2 % (−2.8 to +0.3) | |
| GETs of 64 KiB, 16 x 1 | −2.4 % (−3.8 to −0.3) | |
| batches of 16, 16 x 4 | −1.8 % (−5.5 to +0.6) | |

No p99 is shown to be higher, and peak RSS is the same within 2 MiB.

### Lookups

| change | where it is done too | result |
|---|---|---|
| The tags of both buckets are compared in one SSE2 register, without a branch between them | DPDK's `rte_cuckoo_hash`, folly's F14, Velox | single GETs −37 % at the time; an instruction less between a miss and the next lookup's |
| The server's warm-up hands what it found to the lookup (`Cache::warm`, `get_warm`), which then does not search again | group prefetching for hash joins (Chen et al., 2004), VPP, DuckDB | `bigwarm` −20 % |
| `get_many` is a pipeline of steps, not a pass ahead of a loop | the same | batches of 512 −28 %, of 16 −12 % |
| An insert searches its buckets once; a removal compares addresses, not keys | | `bigevict` −1.9 % |
| Keys are compared inline with loads that overlap, not by `memcmp` | Arm's optimized-routines, ClickHouse's `memequalWide` | GETs −18 % instructions, about −1 % time |

### Writes

An overwrite spent 27 % of its time on the lock of the shard's mutex, with nobody else there. A
locked instruction waits until the stores before it are done, and those went to a chunk that was not
in the CPU cache. Most of what follows takes such a wait away.

| change | where it is done too | result |
|---|---|---|
| An entry's two handles are taken and dropped at once, with plain stores while nobody else has one | libstdc++'s `shared_ptr` | overwrites −6.6 to −11.8 %, evicting SETs −3.7 to −5.0 % |
| An overwrite takes its queue slot over without reading it | | `bigsets` −13.4 % |
| It asks for the slot's line and leaves the store to the next hold of the mutex (`Queues::pending`) | the prefetch queue of OCaml 5's marking | `bigsets` −23.0 %, `bigevict` −7.9 % |
| A queue's two ends are reached by pointer | | `notl` −8.4 % |
| Each entry that leaves a queue fetches the header of the one 5 places back and what evicting the one 2 back touches | OCaml, Linux's page reclaim, LeanStore | batches of evicting SETs −11.9 % |
| The slab's next free chunk is fetched for writing | tcmalloc's `PrefetchNextObject` | overwrites −2.7 to −6.1 %, evicting −3.6 to −4.5 % |
| A thread's stock of chunks is a pointer, a length and what is left: one compare | jemalloc's bins | `notl` −3.2 % |
| A long value's last line is fetched for writing before it is streamed | | SETs of 1 to 16 KiB −2.8 to −6.3 % |
| A bag of retired entries holds one type, a word each | | a third of the memory, time level |

**The first eviction after a while.** Warming per eviction left a shard that seldom evicts without a head
start; the base fetched the tails after every write. `rare100` to `rare10000` time the one evicting SET
among so many overwrites, against main (`139b121`), 10 to 12 restarts:

| evictions | that SET, with the tails' headers kept warm | as it is now |
|---|---|---|
| 1 in 100 | −17.8 % (−20.1 to −15.5) | −34.2 % (−35.6 to −33.1) |
| 1 in 1000 | −13.4 % (−16.5 to −7.9) | −38.2 % (−41.9 to −35.9) |
| 1 in 10,000 | +11.3 % (+5.9 to +16.4) | seven runs, −20 to −2 %; the last −10.1 % (−15.7 to −3.1) |

Neither the victim's buckets and chunk nor the code, kept warm for a test, changed that. A time stamp
moved from one point of the SET to the next in turn, one in each, showed where it waits: 200 to 290 ns, on
main too, in the push of the new entry. It ends the youth of the entry 64 places back, whose slot and
header are two misses, one after the other, and writes a slot whose line is long gone as well. So after 32
writes that evicted nothing, one write in eight to a full shard now fetches these and the next victim
(`Queues::keep_warm`). The quiet writes take as long as without (−1.7 %, −4.0 to +1.9), and so do
batches of evicting SETs (+1.0 %, −1.0 to +1.8).

### Connections and frames

| change | result |
|---|---|
| A send that is taken whole completes without a completion (`CQE_SKIP_SUCCESS`, `MSG_WAITALL`) | one connection: one `io_uring_enter` a request, not two, −3.5 to −4.2 % CPU; 16 connections unpipelined +1.0 to +1.4 % |
| Send buffers up to 1 MiB in all stay with a busy worker, trimmed each second | GETs of 4 KiB −6.1 % |
| A connection's requests are cancelled by their user data | closing one with 6,000 idle: 819 → 51 µs |
| The connections of a batch of completions are fetched ahead | 256 x 1: user time −7 to −12 %, total within noise |
| Runs of GETs have a loop of their own; keys go through on the stack | in process, a frame of 16 GETs −24 %, 16 SETs −10 %, a batch of 16 −7.8 % |
| HTTP answers are written into the connection's buffer | with the next row, GET −78 %, SET −54 % in process |
| A head like the last one on that worker is told by comparing bytes, and only what differs is parsed (`Template`) | as inline caches of JavaScript engines and market data feeds do |
| HTTP requests of several connections are warmed together | was missing since round 51. A GET that is in the CPU cache as it is takes 48 ns more |

### Memory

A cache below 128 MiB takes memory 256 KiB at a time, as more entries fit (round 38), and sat on
4 KiB pages for it. The background thread now has the kernel make a huge page of every 2 MiB that is
all in use (`MADV_COLLAPSE`, Linux 6.1), and splits it again when a part goes back. At 120 MiB
evicting SETs take 11.3 % less time (8.8 to 14.5) and warmed GETs 11.0 % (9.1 to 12.1), for 125.7 MB
resident in place of 125.4; on the whole server no difference was found.

**Lengths that change.** What is freed at one length lies in a list that no other length can use. Until
now only the background thread's tick, every 250 ms, turned such lists back into memory for all, and
then up to 53 spans of 256 KiB at once. That left no holes for the entries to move into, so their
copies took new memory; `rebalance` charged the entries for all of it, and for the pool that they had
just filled once more. A cache whose lengths drift lost a quarter of its capacity that way, and `scan`
at full speed four points. Now

- at most 1/64 of what is resident moves at a time, and the next spans follow at once;
- the slab wakes the background thread when it has to grow while its lists are long;
- the budget is computed after the moving, and counts of the pool only what was in it when it last
  could not serve a chunk;
- a span is emptied when that frees 1/16 of what has to move (it was 1/8);
- a huge page is made only after 4 s in which none was split, 5.5 % less time where lengths drift.

| cache | misses | in use, MiB | resident at most, MiB |
|---|---|---|---|
| `scan`, 32 MiB, 4 shards, a tick every 50,000 requests | 55.0 → 51.1 % | 27.8 → 31.7 | 36.7 → 33.4 |
| the same, every 10,000 | 51.2 → 51.1 % | 31.5 → 31.9 | 35.5 → 33.5 |
| `turn`, the same, every 50,000 | 56.3 → 56.2 % | 30.1 → 31.1 | 41.4 → 31.7 |
| `scan` on the server, 32 MiB | 52.1 to 55.1 → 51.2 % | 22 to 24 → 30.7 | 44 to 48 → 34 |
| `drift`, 256 MiB | | 192 (128 at worst) → 242 (235) | 277 → 261 |

`drift` itself takes 18.8 % less time than on main (11.7 to 23.4), with 26 % more in the cache. The mean
resident size rises with that, 232 to 258 MiB.

Moving a little at a time also ends the stalls. A 64 MiB server, half SETs at a fixed rate, lengths
going from 256 to 860 bytes and back in steps of 1.2 s; medians of the slices:

| | p99 | p99.9 | worst p99 of a slice |
|---|---|---|---|
| 1 worker, 100,000 requests/s | 4.7 → 1.3 ms | 9.8 → 3.0 ms | 18.0 → 2.8 ms |
| 2 workers, 200,000 requests/s, 4 runs | 3.8 to 6.0 → 0.8 to 2.8 ms | 8.4 to 10.9 → 2.8 to 5.1 ms | 8 to 16 → 2 to 38 ms |
| 1 worker, one length | 0.53 → 0.35 ms | 2.4 → 2.0 ms | 4.5 → 1.9 ms |

With two workers three of the four runs had one bad slice in the new build, 21 to 38 ms, and the fourth
none. In the one run of the three that recorded it, the hypervisor had taken 60 ms of the CPUs' time
during that slice, more than in any other.

### Hit ratio

The policy decides as before: without maintenance all 104 cells of 13 workloads at four sizes are the
same as main's (`139b121`), to the hit. What is gained comes from the memory above. With the server's
maintenance every 10,000 or 50,000 requests, at 8 MB, 32 and 128 MiB, 78 cells gain 0.42 points on average
over three seeds, most `scan` and `loop` at 32 MiB (+2.8 and +2.4) and the smallest cache (up to +1.9).

Seven were lower, by 0.0004 to 0.041. With 14 other seeds six of them were run again: two are higher, one
is undecided, and three still are lower, all at 32 MiB: `turn` by 0.046 (± 0.016) and `decay` by 0.013
(± 0.012), both every 10,000 requests, and `shift` every 50,000 by 0.003. There the cache holds more than
main's, 32.0 MiB for 31.4 in `decay`. The policy is not at its best at a constant size: main without
maintenance, with all of 32 MiB, has 0.014 less in `decay` than with a budget that maintenance moves up
and down, and 0.005 less in `shift`. That is what this cache now has, within 0.002. In `turn` it does not
explain all.

**One hit against a spared tail, taken out again.** An entry hit once moves to FREQUENT while one in 17
such entries proves wanted. For a while this round compared them with what they push out instead: one
promotion in 32 was a trial, of a one-hit entry or of an unhit tail given another pass, as caches in CPUs
settle such questions with a few sets that try the other policy (set dueling, DRRIP; SHiP learns which
insertions pay). Points of hit ratio, recordings replayed in process at two sizes, without TTLs:

| traces | cells | mean | median | worst | best |
|---|---|---|---|---|---|
| Meta, other parts of the datasets it was tuned on | 12 | +1.34 | +1.24 | +0.12 | +3.62 |
| 12 Twitter clusters it had not seen | 24 | +0.83 | 0.00 | −0.26 | +7.44 |

But over 12 hash seeds it lowered 10 of the gate's 26 rows without maintenance: `burst`, `queue` and
`decay` by 0.011 to 0.041 points, which the trials cost whatever they find, and `busy` at 28 MB by 0.23,
where what they found was wrong. A change of the hit ratio has to win without losing elsewhere, so it went.
Making the trials rarer moved the loss:

| trials | result |
|---|---|
| of one-hit entries one in 128, of tails one in 32 | `burst` and `queue` lose nothing; Twitter's 14 at 16 MiB gains 0.33 less, `lfu` in 1.4 MB loses 0.15 |
| both one in 128 | `decay` −0.01 for −0.04; `busy` at 32 MiB −0.30, as a change is noticed later |
| of tails one in 128 while the answer is clear, or has not changed for 128 trials | `decay` −0.02; `busy` at 32 MiB −0.6 to −0.8 |

**The gate is exact now.** A row could lose 0.10 points unseen, and that policy could be put in or taken
out within it. Any other number fails now, in both directions; for that a cache with a hash seed leaves
the process's peak memory out of its maintenance. `thrice` is new, the pattern the traces above gain by:
keys that are read twice, and one in ten of them once more much later. 55.5 % of hits at 32 MiB, and 56.8
with the policy that went. What the memory above gains is held by 30 rows with maintenance: four at 32 MiB,
and every workload at 8 MB and at 128 MiB. Main is lower in 28 of them and level in two.

### Tried and dropped

| tried | result |
|---|---|
| AVX-512 for two buckets at once | slower than SSE2 on both |
| Hash and key compare with AVX-512 and VAES | single GETs +75 %: a 64-byte load right after the key was written waits for the stores |
| Building for `x86-64-v3` or `-v4` | nothing by itself |
| A lookup that ends at the home bucket if nothing overflowed from it, counted in spare bits | at half load warmed GETs −5 %, but `varied` +3.1 %, `notl` +2.4 %; at 85 % load misses +43 % without a second switch |
| **Pins without a barrier**: a slot stays set after an unpin and is taken back as a biased lock is, with `membarrier` | single GETs −4 to −25 %, the server nothing, as it pins once a batch. The review found a race: a flusher that slept between its barrier and its look at the slots could clear one another thread had meanwhile pinned at a newer epoch. Not worth its risk |
| A shard mutex that spins 100 to 1,000 times | up to −15 % with 3 threads, up to +20 % with 6 on 3 CPUs |
| Warming victims at 1/0, 3/1, 8/4 or 12/6 places | the first worse, the others as 5/2 |
| `prefetchw` for a victim's slot, header and chunk | not settled: level in the engine, −7 % (−23 to +10) on the server |
| Units of 2 MiB for caches from 32 MiB | faster, but round 38 found that fewer entries fit |
| Registered files, a registered ring, staggered receive buffers | nothing shown; send zero-copy, NAPI and bundles were not tried on loopback |
| `max(idle, grown)` in `rebalance`; giving back 1/16 a tick | `scan` missed 53.7 % in place of 55.0, `busy` 3.8 points more in the one pair run; nothing. The cause is dealt with above |
| Emptying a span for 1/8 of what moves, 1/32 or 1/64 | `zipf` 0.06 points worse; no better than 1/16 |
| Splitting huge pages before `shed` gives back parts of them (`MADV_COLD`) | about 14 of 1,350 MiB, within the scatter |
| Never admitting on one hit | Meta +2.6, Wikipedia's uploads −2.3, `lfu` −2.4, `loop` −2.5 |
| A fixed RECENT of 10 % | Meta up to +2.7, `shift` −20, `turn` −15 |
| Two to four ghosts a free slot, or older ghosts | +0.1 on real traces, `busy` −1.5 to −3.5 |

### Read

DPDK, folly, Velox, DuckDB, VPP, ClickHouse, Arm's optimized-routines, tcmalloc, jemalloc, SLUB's
sheaves, OCaml 5's `major_gc.c`, Linux's `vmscan.c`, `memcontrol.c` and `io_uring`, LeanStore, upb,
liburing's `proxy.c`, Go's `mgcpacer.go`, RocksDB's write buffer manager, HotSpot's biased locks,
folly's asymmetric fences, liburcu, DRRIP and SHiP. OCaml puts what it is about to mark through a
short queue, so that it has arrived by the time it is needed; the slot written by the next hold and
the warming per eviction are both made after that. Go does not count its free heap as overhead, nor
RocksDB memory that is on its way back, as `rebalance` now does not.

### What is not covered

- `Pages::shed` gives back parts of huge pages: RSS falls at once, the machine's free memory only when
  it runs short. On a 2 GiB server whose values grow from 500 bytes to 200 KB the gap was 104 to
  211 MiB, and is 26 with what moves above (one run).
- On that server the peak still passes the capacity for a moment, 2,452 MiB (2,550 before).
- Caches beyond 4 GiB: each time the background thread is woken it looks at every span, 4,096 a GiB.
  At 4 GiB and 0.9 to 1.9 million SETs a second of changing length it takes 26 to 48 % of a CPU, and
  took 25 to 45 % before.
- The hit ratios in `bench/compare` and `bench/hitratio` were measured before this round.
- Miri finds no undefined behaviour and no race in the engine's tests, and of 176 passes 115. 55 ran
  into a limit of 2 to 3 minutes without a finding, among them those that move entries between spans:
  small versions of two of these pass, a reader reading meanwhile. Six fail for what Miri is: too slow
  for deadlines of a second, and without memory that is only reserved.
- aarch64: it compiles, and prefetches now, but nothing was measured there. No real network card.

## A mass delete holds up no write (2026-12-23)

`slab::maintain` gave back the spans that a mass delete had emptied with the pool locked for all of them, a
chunk at a time, and every write that had to carve one waited. Now each span is given back in a hold of its
own, as the few stretches of memory its chunks make up, which is less work as well. The long lists of free
chunks are looked through outside their lock, or 4,096 at a time.

20 million 8-byte values in 64 shards deleted by one thread, while one writes values of up to 4 KB and
another 8-byte ones, with the crawler running, three runs each on four CPUs:

| | longest writes of up to 4 KB, ms | of 8 bytes |
|---|---|---|
| before | 418 to 630, then 383 to 469 | 43 to 103 |
| after | 34 to 55, then 13 to 15 | 34 to 55, then 14 to 16 |

What was the longest then, a shard's queue being compacted in one hold of its lock once more than half of it
is holes (about 10 ms for the 150,000 entries left in each here), is done 256 slots at a time since: each delete
closes that many, and the background thread what is left. Entries move towards the back of the queue, not off
its front and on again, so they keep their order while others are pushed and popped. The same run, both kinds
of write together, three times each; and one shard's entries deleted in random order by a single thread:

| | in one hold | 256 slots at a time |
|---|---|---|
| writes that took over 2 ms | 261 to 283 | 34 to 139 |
| longest write, ms | 16 to 40 | 6 to 13 |
| longest delete of 3 million, ms | 61 to 64 | 1.4 to 2.2 |
| ns a delete, of 3 million | 396 to 457 | 405 to 417 |
| ns a delete, of 300,000 | 256 to 281 | 280 to 291 (once 578) |

## A span that cannot be emptied yet does not hold up the others (2026-12-24)

What is being moved out of spans at a time is limited to 1/64 of what is resident. A span counted for what had
to move when its turn began, for as long as it lasted: up to 16 turns of the background thread, 4 s, if one
chunk of it could not come back, because a thread at rest had it cached or somebody held the entry. A few such
spans stopped all others, and free chunks of sizes no longer written piled up at the entries' cost. Now a span
counts for what is still in it. Values of drifting sizes, 200,000 operations a second, beside six threads that
wrote once and then rest: the entries had 60 % of a 120 MiB capacity on average before and 74 to 86 % after,
of 128 MiB 53 and 77 %; of 32 MiB 50 % both times, since there the rest is too much of all there is.

## The capacity holds at every moment (2026-12-24)

`bench/compare/hard.sh` (its README has the patterns) sends the worst traffic we could think of and reads the
server's memory every millisecond. A server of 128 MiB passed its capacity in 9 of 11 patterns, by up to 109 MiB:
the budget was fitted every quarter of a second, and what was written in between had no limit. Now it peaks at
no more than 7 MiB above it, of which 4 are the program (512 MiB: 10, 1 GiB: 14).

**How.** What the slab and the large entries hold is counted as they take it, and compared with what the capacity
leaves them; everything else is read from the kernel, every 2 ms while there is work. Past it, whoever writes next
makes room first and the others wait: free pages go back, units with little in them are emptied, and then entries
are evicted (`Cache::make_room`). It works in rounds of a few MiB, since a copy takes memory before the original
gives it back. Two things settle how often that happens: the budget follows what fits, and keeps a little more free
each time room had to be made.

**Memory nobody counted.** A large value was received into all of its remaining length, though only the next 64 KiB
of it were counted: 5 to 13 MiB with 64 connections. Now a receive gets what is counted, and that grows with
what has come. Receive buffers are at most 1/32 of the capacity.

**Nothing to evict.** What clients have under way is not the cache's to drop. The first version waited 50 ms for
room at every write even if there was none to be had: with 200 clients that stopped in the middle of a 1 MB value,
a 128 MiB server did 141 requests a second instead of 390,000. Entries now go down to 1/64 of the capacity, and
from there the ceiling gives way. (That left a cache of 1 to 8 MiB with 1/64 for good, since threads and
connections take a few MiB themselves: 25 % hits instead of 54 % at 2 MiB. So it is 2 MiB at least, or half
of a smaller capacity.) Such a server comes to 203 MiB and serves 430,000 (before all this, 258 and
390,000). A value is accepted if it fits half the capacity's share of a shard, however little the budget is.

**What the allocator keeps.** `malloc_trim` leaves what is free at the top of every arena but the first, so what a
worker's largest buffers had once taken was charged to the cache for good: after a burst of refused 20 MB values a
128 MiB cache held 99 MiB, for 120 before it. A worker now has its own arena's top go back, too
(`crates/wire/tests/trim_allocator.rs`), and the cache comes back to 115.

**A bug that was there before.** With a few entries left, in units a resting thread keeps from being emptied, the
background thread moved those entries from one new unit to the next, up to a thousand times in a row: 72 MB of
copies for four entries of 1 KB (`crates/core/tests/stragglers.rs`), now 6 KB.

### What it costs

Before and after, medians of 5 runs, four threads and 64 connections or fewer.

| | before | after |
|---|---|---|
| GETs, requests/s | 4.14M | 4.17M |
| 30 % SETs, all fits | 2.97M | 3.15M |
| 30 % SETs, evicting | 2.69M | 2.80M |
| SETs only, evicting | 1.68M | 1.77M |
| 200 KB values, full cache | 47.8k | 48.6k |
| 1 MB values, full cache | 11.4k | 11.5k |

- The six rows are level, which is all that five runs on a small shared machine can say.
- Under the hard patterns a request takes more CPU: 20 to 29 % in `scan`, `drift` and `expire` (0.97 µs for 0.81,
  3.36 for 2.65, 2.69 for 2.08), 5 to 19 % in the others, and 6 % less in `storm`.
- A full cache of 200 KB values holds 2 % less, and 47.4 % of its GETs hit for 49.1 %.
- `rude` and `stuck` hit 13 and 26 % for 80 and 88 %: what clients hold there used to come on top of the capacity.
- The longest wait of a small request was 145 ms, in `flip`, when a cache full of tiny values has to go for large
  ones all at once; 50 ms before.

### Tried and dropped

- One arena of glibc's for all threads, or two. After all of the patterns a 128 MiB server holds 7 to 12 MiB less
  than a new one, most of it in holes in the arenas; with one it loses 1. But writes that all evict took 11 to
  14 % longer, and 200 KB values 6 to 8 %.
- More room for entries whatever clients hold (1/8 of the capacity rather than 1/64): `rude` peaked at 145 MiB.
- Moving entries rather than evicting them for as long as anything is free: copies took up to 11 MiB themselves.

## Round 59: what the CPU guesses wrong, and whose line it writes (2026-12-24)

A search for what is left on the hottest paths of GETs and SETs at the level of the CPU: bounds checks,
vector compares, copies past the cache, lines that several CPUs write. What a cache has many of was not
to grow for it; only globals were given lines of their own. Base `2b4ca2f`, 4-vCPU VM (2.1 GHz, Linux
6.18, AVX-512), no PMU. Times are from `bench/ab/pairs.py`, medians of paired slices with their 95 %
interval, 6 restarts; one that crosses 0 shows no difference.

Few instructions were left to save. What a run of 16 requests still waited for were branches that the CPU
cannot learn: which shard a key is in, which of a bucket's slots has it, where in a line an entry begins,
whether a request is a GET or a SET. `callgrind --branch-sim=yes` finds them by source line without a PMU.
Each is now a mask, a maximum, or a loop whose length goes by something that stays the same. Of what
callgrind's simple predictor gets wrong for each request a quarter is gone: 1.8 → 1.3 in `hot-get16`,
7.0 → 5.3 in `hot-set16`, 7.5 → 5.5 in `evict16`.

### Result

In process, ns per operation. `hot-` is a set small enough for the CPU cache, the others are not; a number
at the end is the requests in a frame run (`bench/frames`):

| scenario | before | after | | 95 % |
|---|---|---|---|---|
| `hot-get16` | 52.2 | 41.5 | −20.5 % | −20.8 to −20.2 |
| `hot-set16` | 202.0 | 155.7 | −22.9 % | −23.4 to −22.5 |
| `hot-mix16` | 75.3 | 64.0 | −15.1 % | −15.5 to −14.7 |
| `hot-shortset16`, values of 16 bytes | 166.5 | 120.2 | −27.6 % | −28.0 to −27.0 |
| `hot-short16` | 47.6 | 45.2 | −5.2 % | −5.8 to −4.9 |
| `hot-get1` | 109.2 | 102.0 | −6.6 % | −8.0 to −5.0 |
| `hot-set1` | 237.3 | 203.9 | −14.0 % | −14.9 to −13.5 |
| `get16` | 78.2 | 74.2 | −5.9 % | −6.6 to −4.0 |
| `set16` | 243.6 | 204.3 | −16.0 % | −16.3 to −15.5 |
| `shortset16` | 191.7 | 154.9 | −19.2 % | −19.4 to −19.0 |
| `mix16` | 103.5 | 96.5 | −6.2 % | −7.1 to −5.5 |
| `evict16` | 225.8 | 203.0 | −10.0 % | −11.1 to −9.3 |
| `set1` | 259.9 | 232.6 | −10.5 % | −11.1 to −9.7 |
| `get1` | 137.6 | 134.9 | −1.8 % | −2.4 to +0.1 |
| `batch16` | 94.4 | 90.9 | −2.5 % | −3.8 to −1.7 |
| `len16` | 103.0 | 100.8 | −2.1 % | −2.9 to −1.4 |
| `miss16` | 36.8 | 35.6 | −6.6 % | −10.8 to +0.3 |
| `http16` | 406.7 | 402.4 | −1.2 % | −1.8 to −0.7 |

The engine alone (`bench/engine`), and with three threads:

| scenario | before | after | | 95 % |
|---|---|---|---|---|
| `biggets` | 134.7 | 120.2 | −9.1 % | −10.2 to −5.6 |
| `evictbatch` | 315.9 | 299.6 | −5.7 % | −6.2 to −5.4 |
| `evict16k` | 1335 | 1237 | −4.7 % | −6.2 to −3.6 |
| `notl` | 244.8 | 238.3 | −3.7 % | −5.5 to −2.0 |
| `bigsets` | 319.9 | 299.6 | −3.1 % | −3.8 to −2.2 |
| `evictmany` | 195.5 | 191.4 | −2.3 % | −2.8 to −1.5 |
| `varied` | 119.5 | 118.5 | −1.3 % | −1.7 to −0.6 |
| `gets` | 100.7 | 100.3 | +0.2 % | −5.4 to +4.3 |
| `evict2k` | 502.4 | 510.0 | −0.3 % | −1.0 to +0.5 |
| `mtruns` | 880 | 824 | −9.1 % | −13.4 to −5.3 |
| `mthot` | 1088 | 1019 | −5.2 % | −8.5 to −1.3 |
| `mtevict` | 1217 | 1116 | −6.1 % | −15.1 to +4.1 |
| `mtgets` | 94.9 | 89.2 | −2.2 % | −8.8 to +1.7 |

**The whole server.** Over loopback most of a request is the kernel's, and little of this shows. Saturated,
one worker, 6 restarts, `bench/ab/serve.py`:

| workload | CPU per request, ns | | requests/s |
|---|---|---|---|
| 50 % SETs, evicting, 64 x 16 | 832 → 815 | −2.8 % (−4.9 to −0.4) | +2.4 % (+0.6 to +4.3) |
| SETs, 64 x 16 | 817 → 811 | −1.0 % (−3.3 to +0.6) | +1.0 % (−0.5 to +3.2) |
| GETs, 64 x 16 | 643 → 636 | −0.6 % (−2.1 to +0.9) | +0.9 % (−0.7 to +2.0) |
| 10 % SETs, 64 x 16 | 690 → 691 | −1.3 % (−4.0 to +1.0) | +1.7 % (−1.0 to +4.4) |
| batches of 16, 16 x 4 | 5505 → 5421 | −1.6 % (−4.3 to +0.4) | +1.9 % (−0.6 to +5.5) |
| GETs, 256 x 1 | 8732 → 8390 | −6.5 % (−15.0 to +2.6) | +7.1 % (−5.3 to +19.5) |
| GETs, 1 x 1 | 24563 → 24811 | −0.5 % (−1.6 to +1.2) | −0.1 % (−1.3 to +0.6) |

Only the first is shown to be faster. No p99 is shown to be higher, and peak RSS is the same. The time that
the server spends in its own code, apart from the kernel's, went for SETs from 373 to 345 ns (−8.8 %, −13.5 to
−0.9, 40 pairs), of 881 in all; for GETs from 135 to 128 of 746 (−2.3 %, −12.8 to +5.6).

The policy is the same to the hit: the gate of `bench/hitratio` passes unchanged, and so do the checksums of
all answers in `framesbench <scenario> check`.

### Branches

| change | result |
|---|---|
| A run's keys are grouped by shard with one vector compare of their shards' numbers and a bit mask of who is left (`run.rs`), not a scan with a branch on each | `hot-set16` −10.3 %, `hot-shortset16` −14.0 %, `set16` −6.7 % |
| An entry's lines are prefetched in steps from where it starts, not from where its first line does: how many steps goes by its size alone | `hot-get16` −13.4 %, `hot-set16` −2.4 % |
| A SET in a run does not prefetch the chunk it replaces, whose lines the run has asked for already | `hot-set16` −5.0 %, `set16` −4.8 % |
| `check_fits` lets what is far from every limit pass without its exact cost | `hot-shortset16` −2.4 %, `hot-set16` −1.4 % |
| Whether a request among others is a GET or a SET picks where its key is, by a conditional move, and the reads of a run are the bits of a mask | `evict16` −3.1 %, `hot-mix16` −1.3 % |
| The oldest ghost of a bucket is the maximum of one packed number, age above place: of two, the compiler makes a branch. The writer's search compares both buckets at once, as the readers' does since round 58 | `evict16` −1.3 %, `evictbatch` −1.0 % |

### Lines

| change | result |
|---|---|
| The slab's globals lie by who writes them: what is settled at the start, the counts and the lists of free memory have 128 bytes or more each (`Apart`). A magazine that is refilled or spilled takes its chunks span by span, and updates a span's count once | `hot-set16` −2.9 %, `evict16` −2.1 % |
| A shard's fields are in the order writes need them: an overwrite takes the two after the mutex and one of its queue's, what only evicting needs comes behind. 1,024 bytes as before, held by assertions | `mtevict` −4.1 to −4.7 %, `mtruns` −4.2 %; with one thread `evictbatch` +1.2 %, `hot-batch16` +1.9 % |
| To get there: a lease table is one pointer until there is a lease (56 → 8 bytes); a queue's block keeps its own bound on deadlines, not a second `VecDeque` | |
| `has_ttl`, which every write reads before it takes the mutex, lies on the line that readers share | in the rows above |

### Bounds checks and instructions

A bounds check never fails, so it is predicted and costs little. What went:

| change | result |
|---|---|
| A shard's number is the high half of the hash's product with their count, below it whatever the hash, not a shift with one shard as a case of its own; the loop that prefetches an entry's lines is not unrolled for eight at a time, when it takes two or three | `hot-get1` −4.9 %, `hot-get16` −3.1 %, `get16` −2.4 %, `hot-set16` −2.3 % |
| The parts of an answer are copied after one look at the room; a run's kind and its hits are counted with fewer steps | `hot-get16` −3.5 %, `hot-short16` −3.7 %, `hot-mix16` −1.5 %; `hot-set16` +0.4 % |
| A queue's block is found without a check | not measured alone |

### Tried and dropped

| tried | result |
|---|---|
| Nightly, the same code | level everywhere; what would have been of use (`select_unpredictable`, `as_chunks`) is stable |
| Copies past the cache with AVX-512 from 1 KiB | `evict16k` +2.4 %, the rest level. The 256-bit ones, from 1 KiB as before, stay |
| Short copies with a masked AVX-512 load and store | SETs +4 %, `hot-get16` +13 % |
| Short copies inline, with loads that overlap | nothing |
| Compare the ops of a frame run as one 16-byte word | `hot-set16` +1.7 %: a wide load right after narrow stores waits for them |
| Prefetch four or two lines a step, clamped to the entry | `hot-len16` −1 to −4 %, but `hot-get16` +3.7 and +1 %, `get16` +2.9 % |
| No prefetch of the tails of the entries a run replaces | `hot-set16` −2.8 %, `set16` +12.7 % |
| A shard of 768 bytes | two instructions more for each GET to find it |
| Unlock the shard's mutex with a plain store | −0.8 % at best, `evictbatch` +0.7 % |
| Each size class's lock on a line of its own | `mtsizes` +0.8 %, `mtruns` +0.6 %, neither shown |

### What is not covered

- The slots of the epoch share a line with the counts of large memory, which only entries over 64 KiB write.
  No scenario shows it.
- aarch64: nothing was run or measured there, and `run.rs` compares one shard at a time. No real network card.
- Miri finds no undefined behaviour in 18 of the engine's tests that go through what changed, among them the
  vector compare of `run.rs`, the packed maximum of ghosts and the closing of a queue's holes. Four more ran
  into a limit of 2.5 minutes or longer without a finding. The rest were not tried this time.

## The same code, simpler, and what its dependencies could give (2026-12-25)

Engine, server, clients and their tests say the same in some 800 lines less. Nothing was to become slower: the 31
scenarios of `bench/engine` and `bench/frames` are between −2.0 % (`batch16`) and +0.3 % (`churn`, where a build
against itself differs by as much) in instructions, all answers and the hit ratios are the same. A whole server
under load is level with the one before: CPU of a request −2.0 % (−4.3 to +2.6) for GETs, 16 in flight on each of
64 connections, −0.4 % (−3.2 to +2.7) for batches of 16.

The client and the wire crate take their locks from `parking_lot` now, as the engine and the server did. One place
had to change for it. The client has a lock for each of 64 parts of the keys, held while a write is queued to all
zones (`Turns`). One of `std` is 8 bytes, one of `parking_lot` a single one, so all 64 came to lie on one or two
lines. Median of 15 rounds, ns, all threads writing without a pause:

| threads | what | `std` | packed | a line each |
|---|---|---|---|---|
| 4 | lock and unlock | 146 | 178 | 58 |
| 4 | with the two shared locks a write takes | 879 | 1018 | 853 |
| 2 | with the two shared locks a write takes | 436 | 551 | 425 |

They have a line each. With one thread, or a microsecond of other work for each write, all three are level.

### Features of the dependencies

`tracing` and `tracing-subscriber` go without `attributes`, `tracing-log` and `smallvec`, which nothing here uses:
3 crates and 20 KB less, the log is the same.

| tried and dropped | result |
|---|---|
| `tokio` with `parking_lot`, for the client | CPU of a request −0.3 to −7.5 %, none shown; 5 more crates |
| `io-uring` with `direct-syscall` | not shown |
| `rapidhash` with `unsafe` | level in 31 scenarios |
| Profile-guided, trained on the binary protocol | wall time mostly level; HTTP, not in the training, +106 to +165 % instructions |
| `arc-swap` for the client's view and link | CPU of a GET −0.0 % (−0.8 to +0.8) |

### Found, not changed

`FrameWriter` splits its chunk at each body that it queues by reference, which costs an allocation and atomics.
Ranges into the chunk do without: −7 to −18 % of the server's own code for values of 2,000 bytes. With the kernel's
part, nothing is shown for GETs of 4 KiB (+0.6 %, −2.7 to +2.6).

## TLS by AWS-LC (2026-12-25)

`rustls` has its cryptography from `aws-lc-rs` now, not from `ring`, which it deprecates for having no post-quantum
key exchange. Client and server agree on X25519MLKEM768. Between them it was P-384 before, which `rustls` ranks
above X25519 whenever both sides have it, in whatever order they list them.

One handshake, both sides in one process, medians, µs:

| | server | client |
|---|---|---|
| `ring`, P-384 (before) | 788 | 910 |
| `aws-lc-rs`, P-384 | 319 | 440 |
| `ring`, X25519 | 131 | 253 |
| `aws-lc-rs`, X25519 | 116 | 236 |
| `aws-lc-rs`, X25519MLKEM768 (now) | 142 | 351 |

Most of it is the curve, not the library. CPU of the server, with the real client on other CPUs:

| | before | now | |
|---|---|---|---|
| A connection with one GET, one after the other (172 µs without TLS) | 1,664 µs | 837 µs | −50 % |
| The same from a client that still has `ring` | 1,664 µs | 887 µs | −47 % |
| A request, 128 B values | 597 ns | 588 ns | +0.6 % (−6.3 to +4.5) |
| A request, 1 KiB values | 833 ns | 802 ns | −5.2 % (−9.8 to −2.6) |
| A request, 16 KiB values | 9,529 ns | 8,476 ns | −10.0 % (−11.7 to −7.9) |

The changes are medians of pairs with their 95 % interval, for 16 KiB the middle six of eight pairs. A new client is
served by an old server as well, but gains nothing there: they agree on P-384, as before.

The server's file is 2 MB larger (3.1 to 5.2), a third of it AES-GCM for AVX-512. A clean build takes 101 s, not 70,
with two jobs. It needs a C compiler, as with `ring`, and nothing else on Linux.

## Room made at fewer hits, and memcached again (2026-12-25)

Since the capacity holds at every moment, a full cache passed the ceiling again and again: the budget was fitted
to the ceiling itself. Each time, whole units were cleared, with entries that were still wanted in them. Now the
budget stays 1 MiB (at most 1/64 of the capacity) below the ceiling, those next in turn are evicted first and units
are cleared only if that was not enough, and an entry nobody reads is dropped from such a unit only while its
shard is over its budget. The ceiling is where it was.

Ryzen 5 5600H (6 cores, 12 threads), 7 GB, Linux 6.18, loopback. memcached 1.6.47 in podman.

### Hit ratio

`hitratio` over TCP at 40,000 requests/s, servers on four physical cores, values over 1,000,000 bytes refused, no
TTLs. "Before" is `826a9a8`, the last build without the ceiling (`7af5488` in the rows marked *), "main" is
`a0798e0`. GETs that hit, means of 2 runs, or 3 in the rows marked *.

| | limit, MiB | before | main | now | memcached |
|---|---|---|---|---|---|
| `zipf` | 32 | 82.00% | 81.34% | 81.53% | 78.82% |
| `onehit` | 32 | 41.83% | 41.14% | 41.58% | 35.73% |
| `scan` | 32 | 48.89% | 47.40% | 47.80% | 43.06% |
| `shift` | 32 | 75.45% | 71.34% | 75.45% | 70.29% |
| `loop` | 32 | 49.44% | 47.41% | 47.83% | 43.06% |
| `decay` | 32 | 57.81% | 57.05% | 57.55% | 56.92% |
| `lfu` | 32 | 27.19% | 26.39% | 26.61% | 19.80% |
| `burst` | 32 | 59.32% | 57.41% | 59.17% | 57.06% |
| `burst2` | 32 | 69.03% | 67.43% | 68.97% | 66.01% |
| `queue` | 32 | 59.25% | 56.62% | 59.15% | 57.06% |
| `turn` | 32 | 43.88% | 43.34% | 43.64% | 44.89% |
| `busy` | 32 | 67.78% | 63.83% | 65.53% | 53.18% |
| Twitter 52 * | 32 | 88.33% | 87.70% | 88.27% | 85.95% |
| Twitter 52 * | 64 | 89.87% | 89.39% | 89.88% | 89.24% |
| Twitter 45 | 32 | 62.52% | 61.11% | 62.32% | 61.68% |
| Twitter 45 | 64 | 63.91% | 62.67% | 63.80% | 63.41% |
| Meta `mc-1` * | 64 | 85.45% | 84.93% | 85.24% | 87.26% |
| Meta `mc-1` * | 256 | 90.64% | 90.12% | 90.62% | 90.67% |
| Meta `kv-202401-1` | 64 | 80.56% | 79.77% | 80.21% | 81.55% |
| Meta `kv-202401-1` | 256 | 87.01% | 85.69% | 86.84% | 87.32% |
| Wikimedia `text-0` | 512 | 20.69% | 20.62% | 20.61% | 16.06% |
| Wikimedia `text-0` | 1024 | 27.61% | 27.54% | 27.53% | 22.58% |

The first 5M requests of the Twitter clusters (10 % of the keys, reads only), 3M rows of Meta's, 2M of Wikimedia's.
`busy`, `loop` and `scan` are still 1.1 to 2.3 points below "before". At 32 MiB the process is about 2 MiB
smaller than it was; whether that is all of the reason was not measured.

Whole traces, measured with main and not again since: all five days of Meta's memcache trace (598M requests, 34 GiB
of objects) and the week of Twitter's cluster 52 (1.34 billion, 2.3 GiB), at full speed over 32 connections, one run
each, both servers side by side. Such a replay agrees with `hitratio` within about 0.2 points at 256 MiB, and is off
by up to 1 at 64. Resident memory at its peak, and after 20 s of rest.

| | limit, MiB | GETs that hit, oxicache | memcached | MiB, oxicache | memcached |
|---|---|---|---|---|---|
| Meta | 256 | 91.28% | 91.89% | 261, 247 | 264, 264 |
| Meta | 1024 | 94.33% | 94.19% | 1029, 1014 | 1036, 1036 |
| Twitter 52 | 128 | 91.80% | 91.60% | 133, 130 | 139, 139 |
| Twitter 52 | 512 | 94.91% | 94.72% | 520, 513 | 534, 534 |

### Load

`bench/compare/load`, both servers in podman on the host's network, 256-byte values, medians of 3 rounds of 10 s.
oxicache is this change's build, memcached was measured earlier the same day. CPU is `/proc/stat` of the server's
CPUs, interrupts included. With one core its sibling was idle; with four the generator ran on the siblings too, so
the second table is not four times the first. 64x16 is 64 connections with 16 requests under way each.

| one core, both 100 % busy | oxicache req/s | µs a request | memcached req/s | µs a request |
|---|---|---|---|---|
| GETs, 64x16 | 2.02M | 0.49 | 732k | 1.37 |
| 30 % SETs, 64x16 | 1.89M | 0.53 | 765k | 1.31 |
| GETs, 256x1 | 173k | 5.79 | 129k | 7.75 |
| 30 % SETs, 256x1 | 172k | 5.81 | 130k | 7.70 |
| 30 % SETs, 64x16, evicting | 1.91M | 0.53 | 870k | 1.15 |

| four cores | oxicache req/s | busy | µs a request | memcached req/s | busy | µs a request |
|---|---|---|---|---|---|---|
| GETs, 64x16 | 5.13M | 100% | 0.78 | 2.35M | 96% | 1.64 |
| 30 % SETs, 64x16 | 4.44M | 99.9% | 0.90 | 2.00M | 95% | 1.89 |
| GETs, 256x1 | 472k | 100% | 8.47 | 391k | 99% | 10.15 |
| 30 % SETs, 256x1 | 469k | 100% | 8.53 | 386k | 99.6% | 10.33 |
| 30 % SETs, 64x16, evicting | 4.80M | 99.4% | 0.83 | 1.87M | 97% | 1.97 |

- Main's build was within 3.5 % in every row, most within 1 %.
- Peak memory: 131 to 134 MiB with 400k keys (memcached 159), 257 to 259 with a limit of 256 (268).
- In the evicting rows, whose keys are uniformly random, 20.2 and 19.9 % of GETs hit, for 20.4 and 20.1 % on main:
  what the margin costs. memcached: 17.5 %.

### What is not covered

- CI sees what the ceiling costs in hits on `shift` only: the server has to reach 75.3 % there. It got 75.45 % in
  every run, on GitHub's machine too, and main's build 69.7 to 73.7 %. The other workloads came out too close to
  main's, or too far apart from run to run.
- `bench/compare/hard.sh` fails on this machine in `stuck` (137 MiB, for 136) and `wear`, before and after: peaks
  are the same or lower now.

## A value may take all of the cache, however many shards there are (2026-12-26)

Each shard has an equal slice of the capacity, and a value had to fit in one. So more cores meant a lower limit (with
`--capacity 1G` and 16 cores some 60 MB), it moved with what else had memory, and servers of the same capacity could
differ in what they took. Now one of up to the capacity is stored, always, and evicted if there is no memory for it.

**How.** An entry that is large for its shard (over 1/8 of its bytes) is still in one shard's index and queues, but
charged to all of them, an equal part each. The write that stores it then has the shard whose entries cost most evict
what is next in its turn, over and over, until all are within their budget: if that is as large, it makes the room for
all. When one leaves, the other shards find out the next time they would have to evict. The write of a small entry never
takes another shard's lock (`shard/common.rs`).

Large entries nobody has read (over 1/2048 of the budget or 1/8 of a slice, and 4 KiB) have a limit for all of them
together. One that is stored while they are over it takes the place of the oldest of them, not of a thousand small ones.
The limit is learned: it goes up when one that was evicted unread is asked for again, down when one is evicted unread,
by more the more small ones it has the place of. It starts at all of the budget and goes down to a tenth.

A value on its way in is not the entries' yet, so the budget goes down for it, by nearly all if it is that large. It was
not back up when the value was stored, and the next small write evicted what had just come. So the budget goes back up
by as much right before (`Cache::admit`), as far as there is memory. That was not enough while much else was written:

- The background thread looks at what there is, works for some milliseconds, and sets the budget: to what it was before
  the value came. All who set it now do both under one lock, and count what has been admitted and is not stored yet.
- What is kept back for what comes and goes grew whenever room had to be made, to 7 to 20 MiB of 96, and a value of 72
  did not fit beside it. But it is kept for values on their way in, as this one was. So what one costs is taken off it.
- A thread that makes room had found some KB missing before the value was stored, and then evicted what was next in
  turn: the value. It looks again if one was admitted meanwhile.

A cache of 96 MiB in process, four of them at once on 4 CPUs: 4 threads write it anew with values of all sizes, then
one of 72 MiB is stored, and small ones for 200 ms. After the first that was gone by then, nearly all that followed were
too: 271 of 352. Now it is 2 of 1024. These go if what gave way to them is not freed yet.

If others hold the memory (values that clients are slow to send or to read), the budget is a few MiB. Then a value that
is little of the capacity, but over a quarter of that, is not kept at all: what its key had goes, and its memory is free
at once, not when the last reader could be done with it (`Common::passes`).

How many of these were still there after 650 ms of small writes, of values that came in while the server was full of
small ones, with 4 CPUs. None was refused. Before, the server took 16 MiB at the most with 64 MiB:

| | value | over TCP | value | over HTTP |
|---|---|---|---|---|
| 64 MiB | 50 MiB | 24 of 24 | 20 MiB | 16 of 18 |
| 64 MiB | 57 MiB | 24 of 24 | 30 MiB | 6 of 18 |
| 64 MiB | 61 MiB | 0 of 6 | | |
| 128 MiB | 63.9 MiB | 6 of 6 | 40 MiB | 6 of 6 |

With one CPU 47 of 48 of those of 50 and 57 MiB. At 61 MiB there is no memory for it and the program. Over HTTP the body
was received whole and then copied, so it took twice as much for a moment; the next section is about that.

### Hit ratio

16 MiB in process, GETs and a SET after each miss, Zipf keys, 3 seeds. `large` is 200 values of 64 KB to 1 MB,
`larger` 100 of 0.5 to 3 MB. `mixed` has 2 % of its requests for 100 values of 64 KB to 2 MB and the rest for 100,000 of
200 bytes, `mostly small` 0.1 %. GETs of large values that hit / of small ones; in brackets the SETs refused.

| | shards | before | now |
|---|---|---|---|
| `large` | 4 | 53.8% | 54.8% |
| `large` | 16 | 47.1% | 57.0% |
| `large` | 64 | 38.6% (36,544) | 52.8% |
| `larger` | 4 | 34.7% | 41.6% |
| `larger` | 16 | 20.0% (13,902) | 40.7% |
| `larger` | 64 | 0% (24,000) | 29.4% |
| `mixed` | 4 | 63.8% / 42.2% | 64.6% / 45.7% |
| `mixed` | 16 | 63.1% / 53.5% (4,159) | 62.8% / 48.6% |
| `mixed` | 64 | 36.7% / 80.5% (21,335) | 65.9% / 55.0% |
| `mostly small` | 4 | 55.6% / 69.6% | 56.8% / 72.3% |
| `mostly small` | 16 | 53.2% / 74.6% (200) | 53.3% / 74.2% |
| `mostly small` | 64 | 23.4% / 84.7% (1,079) | 51.0% / 74.1% |

Where small values hit more before, it was because large ones were refused, or did not stay.

**All workloads and traces**, in process, one hash seed, against the build before (3bd8eb4). Synthetic: the 13 of
`bench/hitratio` with values of 200 bytes (32 MiB; 1, 4, 16 and 64 shards), of 4, 64 and 256 KiB (64 MiB; 4, 16 and 64
shards), `mixed` (here 100 bytes to 1 MiB) and `few` (one key in a hundred has 64 KiB to 4 MiB, the others 200 bytes;
both with 64 and 256 MiB). Traces: 54 of Twitter's clusters, 8 days of Meta's, 4 of Wikimedia's, 3 of a CDN and 2 of
photos, at one to three sizes with 4 to 64 shards. Points of GETs that hit:

| | rows | the same | more | fewer | most lost | most gained |
|---|---|---|---|---|---|---|
| synthetic, 200 bytes and 4 KiB | 91 | 91 | | | | |
| synthetic, the others | 234 | 107 | 120 | 7 | -0.95 | +25.97 |
| traces | 321 | 240 | 74 | 7 | -0.10 | +7.49 |

- The 7 synthetic rows with fewer hits all have 64 shards: `few` with 64 MiB (`busy` -0.85, `queue` -0.66, `turn` -0.49,
  `decay` -0.10, `thrice` -0.06) and `mixed` with 256 MiB (`queue` -0.95, `thrice` -0.93). All of them have more bytes
  that hit, by 13 to 23 points and by 1: large values are kept that were not before.
- The other way round, 17 rows of `few` have fewer bytes that hit, and more GETs. Most by up to 3 points; `queue`
  and `thrice` by 5 to 10, for 1 to 2 more points of GETs. There a new key is read once or twice, long after its write,
  and never again: a large one that is not read by then goes first.
- The most lost in a trace (`tw-29`, 4 MiB, 16 shards) is luck: with 4 more seeds it has as many as before, or more. The
  most gained: a CDN with 64 shards, and 15 points of bytes with it.
- Some traces go up and down by a point or more with the size and the seed, before and after. `tw-34` with 4 shards
  has 2 to 4 more points with 20 to 22 MiB (means of 3 seeds), 5.8 with 24, half a point with 14 and 16, and 1.2 fewer
  with 18.
- Over TCP, two servers at once with 4 CPUs: the 13 with 200 bytes (32 MiB), 12 with `few` and `mixed` (64 MiB), 4
  traces. No row has fewer hits beyond what differs from run to run (5 runs of each that seemed to).

### What it costs

`bench/ab/pairs.py`, 4 vCPUs of a Xeon at 2.1 GHz, ns per operation.

| | before | now | |
|---|---|---|---|
| `gets` | 54.2 | 53.8 | -3.2 to +1.1 % |
| `bigsets` | 265.0 | 261.3 | -2.0 to 0.0 % |
| `bigevict` | 292.0 | 294.6 | +0.2 to +1.2 % |
| `churn` | 155.5 | 153.2 | -0.9 to +1.8 % |
| `mixed` | 206.0 | 209.7 | +0.9 to +3.7 % |
| `evictbatch` | 213.4 | 219.1 | +2.1 to +3.4 % |
| `evictmany` | 167.6 | 172.1 | +1.9 to +3.7 % |
| `evict512` | 357.8 | 361.3 | -0.8 to +2.1 % |
| `evict4k` | 556.0 | 563.5 | +1.0 to +2.0 % |
| `mtevict` | 768.3 | 806.6 | +3.5 to +5.3 % |

- A write that evicts takes 3 to 8 ns more, for 4 % more instructions: is it wide, may it be large, has the room
  changed. `mtevict` differs most from run to run: +0.6, +3.0 and +4.4 % for the same two builds.
- What a new entry costs is not read back from its header. That was written just before, to a line that is seldom in the
  cache, so it took 30 ns until it could be read: `bigsets` was 12 % slower for it.
- `hard.sh` has the same peaks as before, or lower: with 128 MiB it passes, with 32 MiB `rude` and `stuck` are over, as
  they were. Medians of 8 rounds: `rude`, whose clients ask for 1 MB values and do not read them, peaks at 66 MiB with a
  capacity of 16 (66 before), 72 with 32 (70 to 73), 88 with 64 (88); `flip` at 34 (34), 38 (39) and 68 (68). Small
  servers have more hits there: 34 % for 15 in `rude` with 16 MiB, 18 % for 5 with 32.

### Tried and dropped

- Raising the budget for any value over 1/8 of the budget as it is, rather than of the capacity. On a small server whose
  clients hold most of the memory that is any value: `rude` peaked at 108 MiB with 16, not 89.
- Making room in the entry's own shard first. That one stays as small as it is, however many of its keys are asked for:
  1 point fewer hits with 4 shards and large values alone.
- RECENT's target cut to what is left of a slice, rather than in proportion. With half the cache in large values it was
  all of it, and one read all the time was evicted from FREQUENT.
- No limit for large entries nobody has read (eb77a88). They pushed out small ones that are read: with 64 shards and 64
  MiB `few` had up to 21 points fewer hits than before (`shift`), and 8 to 15 in six others.
- To have fewer of the evicted come back before the limit goes up: at most every third, fourth or eighth, not every
  second. Where most large values are asked for again, that cost up to 20 points.
- A limit that goes down for every large entry evicted, read or not: half the bytes in `queue` and `thrice`.
- Not to read the line all shards share when nothing is taken off a slice, and to hand on whether a new entry is wide
  rather than look again. 9 of 73 more instructions less, and no write was faster.
- To take only as much off what is kept back as the value lacks: the next look found a little less, and 16 of 1344 were
  gone, not 2.
- To count a large entry in FREQUENT for its part alone: it stayed for far too long. In full, but also where nothing
  else is in FREQUENT: a value read all the time was evicted, as every turn was its own.
- To keep every value while others hold the memory: `rude` peaked at 90 MiB with 16, not 68. To store it and then evict
  it: its memory waits for readers that may have it, and `flip` was over 40 MiB in 17 rounds of 24.

## A large value over HTTP goes straight to where it stays (2026-12-26)

Over TCP the rest of a large SET is received into the entry that will hold it, once its key is in (`Session::vacant`).
Over HTTP the body was received whole and then copied into one, so that a value took twice its size while it was stored,
and what the cache held had to make room for both. Now `h1` does as TCP does, for `/set`, `/setex` and `/setxf` with a
`Content-Length`. Of a chunked body nobody knows how long the value is before its end, so it is copied as before, as are
values in a `/batch`, `/add` and `/leaseset`, which are on TCP too.

64 MiB, 4 CPUs, the server full of small values; how many were still there after 650 ms of small writes, and the most
memory the process had:

| value | before | | now | |
|---|---|---|---|---|
| 20 MiB | 16 of 18 | 89 MiB | 12 of 12 | 68 MiB |
| 30 MiB | 6 of 18 | 99 MiB | 12 of 12 | 67 MiB |
| 50 MiB | | | 29 of 32 | 68 MiB |
| 57 MiB | | | 26 of 60 | 68 MiB |
| 61 MiB | | | 0 of 6 | 72 MiB |

Over TCP those of 57 MiB stay. The difference is the client's: `fetch` had 200 connections open here and the TCP client
a handful, and what these take is not there for the value.

Instructions per request (`bench/ab/ir.sh`): `http1` -0.1 %, `httpset1` -0.2 %, `get16` 0.0 %, `set1` +0.2 %.

## The hit ratios CI holds on to (2026-12-26)

`hitratio check` replays values of 200 bytes. Those came out the same to the last hit when large values began to push
out small ones, so CI would have let that pass. There are two more checks now, with jobs of their own
(`bench/hitratio/README.md`): `check large`, the workloads with values of up to 4 MiB in caches of 4, 16 and 64 shards,
and `check traces`, the start of 66 production traces, all 54 of Twitter's clusters among them. Each row has the share
of the bytes that hit, too.

As a test of the test, two builds from before, on 11 rows of `check large` with 64 MiB in 64 shards. The one that pushed
out small values is lower in 20 of 22 numbers, by up to 15.8 points. The one before that, which refused values larger
than a shard's share, is lower in all of them, by up to 10.4 points of the requests and 40.1 of the bytes.
