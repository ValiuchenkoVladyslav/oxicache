# hitratio

Two benchmarks that compare oxicache with memcached.

## Hit ratio

`run.sh` replays one deterministic key trace (GET each key, SET it on a miss, 200-byte values)
against `oxicache-server`, `memcached`, and an in-process exact LRU. `hitratio lib` runs
oxicache's engine in-process instead of over TCP.

```sh
cargo build --release -p oxicache-server
(cd bench/hitratio && cargo build --release)
bench/hitratio/run.sh 4000000            # all workloads; needs `memcached` on PATH
```

`run.sh` sizes oxicache and memcached to hold the same number of items (100k, measured by
filling each). `OXI_CAP`, `MC_MB` and `ITEMS` override the sizes; `ITEMS=0` skips the LRU.

| workload | trace |
|---|---|
| `zipf` | Zipf(0.99) over 1M keys |
| `onehit` | 50 % never-repeated keys mixed with Zipf(0.9) over 200k keys (miss-ratio floor 0.50) |
| `scan` | Zipf(0.9) over 200k keys, with a 150k-key one-off scan every 200k requests |
| `shift` | Zipf(0.8) over an 80k-key window that slides one key every 4 requests |

Miss ratio, 4M measured requests after warm-up:

| workload | memcached 1.6.24, 100k items | oxicache, 100k items | exact LRU, 100k items | memcached, 32 MiB | oxicache, 32 MiB |
|---|---|---|---|---|---|
| zipf | 0.220 | 0.220 | 0.234 | 0.214 | 0.205 |
| onehit | 0.643 | 0.647 | 0.663 | 0.639 | 0.637 |
| scan | 0.575 | 0.568 | 0.606 | 0.565 | 0.567 |
| shift | 0.313 | 0.339 | 0.250 | 0.295 | 0.311 |

On `shift`, oxicache differs from memcached because of the age limits. memcached's clock ticks
once a second, so in a run this fast nearly every item has age 0 and its age limits never fire.
oxicache counts age in writes to the shard, so they do. With the age limits disabled in an
experiment, oxicache scored 0.320 on `shift`.

## Memory per record

`mem.sh [MiB] [value sizes...]` gives both caches the same memory limit, fills them with unique
keys until they evict, and reports resident items and process RSS per item. The results are in
`docs/performance.md`, round 17.
