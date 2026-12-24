# ab

Two builds of oxicache compared on the same machine, by the measures `docs/performance.md`
uses. Run from the repo root.

```sh
bench/ab/build.sh main /tmp/ab/a          # any revision; worktree + release builds
bench/ab/build.sh HEAD /tmp/ab/b
bench/ab/engine.sh /tmp/ab/a /tmp/ab/b    # engine write path: callgrind Ir/op, then ns/op
bench/ab/matrix.sh /tmp/ab/a /tmp/ab/b > cells.txt && bench/ab/summary.py cells.txt
bench/ab/traces.sh /tmp/ab/a /tmp/ab/b meta bench/hitratio/traces/meta-mc-1.10000000.zst
bench/ab/server.sh /tmp/ab/a /tmp/ab/b    # server CPU per request, oxicache only
bench/ab/ir.sh /tmp/ab/a /tmp/ab/b bigwarm bigevict       # instructions per op alone
bench/ab/pairs.py /tmp/ab/a /tmp/ab/b bigwarm bigevict    # ns per op, in interleaved slices
BENCH=framesbench bench/ab/ir.sh /tmp/ab/a /tmp/ab/b hot-get16 hot-http1   # and bench/frames: the server without its sockets
(cd bench/compare/load && cargo build --release --locked)
bench/ab/serve.py /tmp/ab/a /tmp/ab/b get-64x16           # the server, in interleaved slices
```

| script | what | time |
|---|---|---|
| `build.sh <rev> <dir>` | checks `<rev>` out in `<dir>/src` and builds server, CLI, `bench/hitratio` and `bench/engine` into `<dir>/target`. The harnesses are this checkout's, so two builds differ only in the code under test. `bench/engine` needs `Cache::warm`, which revisions before round 58 lack: there the script stops after the others | 2-3 min |
| `engine.sh` | `bench/engine`'s six write-path scenarios: instructions per op from callgrind, then min / median ns per op of 21 pinned runs, builds alternating | ~10 min |
| `ir.sh` | instructions per op of the scenarios named, runs in parallel | seconds |
| `pairs.py` | wall time of `bench/engine`'s scenarios: both builds warmed up at once and timed in turn, a few milliseconds each. The median of the pairs' ratios and its 95 % interval | ~10 s per scenario |
| `BENCH=framesbench` | the two above on `bench/frames`: a worker's loop fed requests by function call, from a received buffer to the answers, for GETs, SETs, batches and HTTP, pipelined and not. `framesbench <scenario> check` prints a checksum of every byte answered, which two builds must agree on | as above |
| `serve.py` | both servers up at once, `bench/compare/load` driving them in turn for 0.2 s each: server CPU per request, requests per second and p99, as ratios within pairs with their intervals, and peak RSS | ~1 min per workload |
| `matrix.sh` | the synthetic hit-ratio matrix of rounds 23-25: 13 traces, 9 sizes, 1/4/16 shards, 4M requests a cell, A then B on one CPU per cell, 3 lanes. Miss ratio and replay time | ~15 min on 4 CPUs |
| `traces.sh` | a production trace in process, A, B and the byte LRU (TTLs ignored) | ~1 min per size for 10M rows |
| `server.sh` | `bench/memtier/compare.sh`'s oxicache side (no memcached): reads, mixes, evicting writes with and without TTLs, server pinned to one CPU | ~4 min per round |

Needs `valgrind` (engine), `zstd` (traces) and `taskset`. CPU numbers assume at least four
CPUs; `CPU`, `LANES`, `SERVER_CPU` and `LOAD_CPUS` move them. On a shared VM only
instruction counts are free of noise. `pairs.py` and `serve.py` cancel most of it: a build
against itself stays within 1 % on the scenarios past the caches (`big*`, `varied`), within
5 % on the 8 MiB ones, where the luck of page placement decides, and within about 5 % for the
server. For the other scripts read wall time as min / median over many alternating runs, and
anything within a few percent as level.
