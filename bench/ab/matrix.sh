#!/usr/bin/env bash
# The synthetic hit-ratio matrix (docs/performance.md, rounds 23-25), two
# builds (bench/ab/build.sh) compared, in process:
#
#   bench/ab/matrix.sh <dir A> <dir B> > cells.txt
#
# Every trace of bench/hitratio at nine sizes (items; 280 B charged each, and
# 32 MiB) and 1, 4 and 16 shards, 4M requests a cell. Each cell runs A then B
# on the same CPU; ${LANES:-3} lanes run at once, on CPUs 1..LANES. One line
# per run: <A|B> <trace> <items> <shards> and the harness's line (miss_ratio,
# secs). Summarise with bench/ab/summary.py.
set -euo pipefail
A=$(realpath "${1:?dir A}")/target/release/hitratio
B=$(realpath "${2:?dir B}")/target/release/hitratio
LANES=${LANES:-3} N=${REQUESTS:-4000000}
cells() {
  for w in zipf onehit scan shift loop decay lfu burst burst2 queue thrice turn busy; do
    for it in 5000 20000 57000 60000 100000 114000 119837 240000 400000; do
      cap=$((it * 280)); [ "$it" = 119837 ] && cap=33554432
      for sh in 1 4 16; do echo "$w $it $cap $sh"; done
    done
  done
}
lane() {
  cells | awk -v l="$1" -v n="$LANES" 'NR % n == l % n' | while read -r w it cap sh; do
    for v in A B; do
      echo "$v $w $it $sh $(taskset -c "$1" "${!v}" lib "$cap/$sh" "$w" "$N")"
    done
  done
}
for l in $(seq "$LANES"); do lane "$l" & done
wait
