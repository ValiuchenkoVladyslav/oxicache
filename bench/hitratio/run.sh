#!/usr/bin/env bash
# Usage: bench/hitratio/run.sh [requests] [workloads...]   (from the repo root)
# oxicache and memcached are sized to hold the same number of items (~100k
# 200-byte values), measured by filling each; the LRU line is an exact LRU of
# that many items, the s3 line a textbook S3-FIFO of that many items.
set -euo pipefail
N=${1:-4000000}; shift || true
WL=${*:-zipf onehit scan shift}
B=bench/hitratio/target/release/hitratio
S=target/release/oxicache-server
OXI_CAP=${OXI_CAP:-33504K}   # ~100k items (measured: fill to capacity, read oxicache_items)
MC_MB=${MC_MB:-29}           # ~100k items at memcached's ~304 B/item
ITEMS=${ITEMS:-100000}      # 0 skips the in-process LRU / S3-FIFO simulators
for w in $WL; do
  OXICACHE_TOKEN=t OXICACHE_TCP_ADDR=127.0.0.1:4433 OXICACHE_CAPACITY=$OXI_CAP $S >/dev/null 2>&1 & op=$!
  memcached -u root -l 127.0.0.1 -p 11211 -m "$MC_MB" -t 4 ${MC_OPTS:-} & mp=$!
  sleep 0.5
  $B oxi 127.0.0.1:4433 "$w" "$N" &
  $B mc 127.0.0.1:11211 "$w" "$N" &
  if [ "$ITEMS" -gt 0 ]; then
    $B lru "$ITEMS" "$w" "$N" &
    $B s3 "$ITEMS" "$w" "$N" &
  fi
  wait $(jobs -p | grep -v -e "^$op$" -e "^$mp$")
  kill $op $mp; wait $op $mp 2>/dev/null || true
done
