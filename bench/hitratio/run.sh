#!/usr/bin/env bash
# Usage: bench/hitratio/run.sh [requests] [workloads...]   (from the repo root)
# oxicache and memcached are sized to hold the same number of items (~100k
# 200-byte values), measured by filling each; the LRU line is an exact LRU of
# that many items.
set -euo pipefail
. bench/hitratio/common.sh
N=${1:-4000000}; shift || true
WL=${*:-zipf onehit scan shift}
OXI_CAP=${OXI_CAP:-27344K}   # 100k items at 280 B charged per 200-byte record (measured by fill)
MC_MB=${MC_MB:-29}           # ~100k items at memcached's ~304 B/item
ITEMS=${ITEMS:-100000}      # 0 skips the in-process LRU
for w in $WL; do
  start_servers "$OXI_CAP" "$MC_MB"
  pids=()
  $B oxi 127.0.0.1:4433 "$w" "$N" & pids+=($!)
  $B mc 127.0.0.1:11211 "$w" "$N" & pids+=($!)
  if [ "$ITEMS" -gt 0 ]; then
    $B lru "$ITEMS" "$w" "$N" & pids+=($!)
  fi
  wait "${pids[@]}"
  stop_servers
done
