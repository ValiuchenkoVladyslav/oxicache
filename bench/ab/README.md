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
```

| script | what | time |
|---|---|---|
| `build.sh <rev> <dir>` | checks `<rev>` out in `<dir>/src` and builds server, CLI, `bench/hitratio` and `bench/engine` into `<dir>/target`. The harnesses are this checkout's, so two builds differ only in the code under test | 2-3 min |
| `engine.sh` | `bench/engine`'s six write-path scenarios: instructions per op from callgrind, then min / median ns per op of 21 pinned runs, builds alternating | ~10 min |
| `matrix.sh` | the synthetic hit-ratio matrix of rounds 23-25: 12 traces, 9 sizes, 1/4/16 shards, 4M requests a cell, A then B on one CPU per cell, 3 lanes. Miss ratio and replay time | ~15 min on 4 CPUs |
| `traces.sh` | a production trace in process, A, B and the byte LRU, with the trace's TTLs and without | ~1 min per size for 10M rows |
| `server.sh` | `bench/memtier/compare.sh`'s oxicache side (no memcached): reads, mixes, evicting writes with and without TTLs, server pinned to one CPU | ~4 min per round |

Needs `valgrind` (engine), `zstd` (traces) and `taskset`. CPU numbers assume at least four
CPUs; `CPU`, `LANES`, `SERVER_CPU` and `LOAD_CPUS` move them. On a shared VM only
instruction counts are free of noise: read wall time as min / median over many alternating
runs, and anything within a few percent as level.
