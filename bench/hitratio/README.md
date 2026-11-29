# hitratio

Look-aside hit-ratio benchmark. It replays one deterministic key trace (GET each key, SET it on a
miss, 200-byte values) against `oxicache-server`, `memcached`, oxicache's engine in-process, an
exact LRU, and a textbook S3-FIFO.

```sh
cargo build --release -p oxicache-server
(cd bench/hitratio && cargo build --release)
bench/hitratio/run.sh 4000000            # all workloads; needs `memcached` on PATH
```

`run.sh` sizes oxicache and memcached to hold the same number of items (~100k, measured by
filling each). `OXI_CAP`, `MC_MB` and `ITEMS` override the sizes.

| workload | trace |
|---|---|
| `zipf` | Zipf(0.99) over 1M keys |
| `onehit` | 50 % never-repeated keys mixed with Zipf(0.9) over 200k keys (miss-ratio floor 0.50) |
| `scan` | Zipf(0.9) over 200k keys, with a 150k-key one-off scan every 200k requests |
| `shift` | Zipf(0.8) over an 80k-key window that slides one key every 4 requests |

Miss ratio at ~100k items, 4M measured requests after warm-up:

| workload | memcached 1.6.24 | oxicache, segmented LRU | oxicache, S3-FIFO (before) | exact LRU | textbook S3-FIFO |
|---|---|---|---|---|---|
| zipf | 0.222 | 0.218 | 0.203 | 0.234 | 0.199 |
| onehit | 0.646 | 0.647 | 0.623 | 0.663 | 0.598 |
| scan | 0.570 | 0.568 | 0.551 | 0.606 | 0.545 |
| shift | 0.313 | 0.336 | 0.428 | 0.250 | 0.428 |

On `shift`, oxicache's segmented LRU differs from memcached because of the age limits.
memcached's clock ticks once a second, so in a run this fast nearly every item has age 0 and its
age limits never fire. oxicache counts age in writes, so they do. With the age limits off,
oxicache scores 0.320 on `shift`.
