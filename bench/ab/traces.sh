#!/usr/bin/env bash
# A production trace (fetched with bench/hitratio/{twitter,meta,wiki}.sh),
# two builds (bench/ab/build.sh) compared in process, with the trace's TTLs
# and without (TTL=0), next to the byte-bounded LRU:
#
#   bench/ab/traces.sh <dir A> <dir B> <format> <trace.zst> [MiB...]
#
# The first fifth of the lines is warm-up unless WARM and REQUESTS (lines)
# say otherwise. ${SHARDS:-4} shards; A, B and the LRU run at once on CPUs
# 1-3. One harness line per run, tagged <MiB> <A|B|lrub> <ttl|nottl>.
set -euo pipefail
A=$(realpath "${1:?dir A}")/target/release/hitratio
B=$(realpath "${2:?dir B}")/target/release/hitratio
fmt=${3:?twitter, meta or wiki} file=${4:?trace file}; shift 4
lines=$(zstd -dc "$file" | wc -l)
[ "$fmt" = twitter ] || lines=$((lines - 1))
warm=${WARM:-$((lines / 5))} n=${REQUESTS:-$((lines - warm))} shards=${SHARDS:-4}
for mb in ${*:-16 64 256 1024}; do
  b=$((mb * 1048576))
  for ttl in 1 0; do
    tag=$([ $ttl = 1 ] && echo ttl || echo nottl)
    { echo "$mb A $tag $(zstd -dc "$file" | TTL=$ttl taskset -c 1 "$A" lib "$b/$shards" "$fmt" "$n" "$warm")"; } &
    { echo "$mb B $tag $(zstd -dc "$file" | TTL=$ttl taskset -c 2 "$B" lib "$b/$shards" "$fmt" "$n" "$warm")"; } &
    { echo "$mb lrub $tag $(zstd -dc "$file" | TTL=$ttl taskset -c 3 "$B" lrub "$b" "$fmt" "$n" "$warm")"; } &
    wait
  done
done
