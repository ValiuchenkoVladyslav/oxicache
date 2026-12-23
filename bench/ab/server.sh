#!/usr/bin/env bash
# The oxicache server, two builds (bench/ab/build.sh) compared, as the
# oxicache side of bench/memtier/compare.sh measures it: the server on CPU
# ${SERVER_CPU:-0}, `oxicache-cli bench` on ${LOAD_CPUS:-1-3}, and the server
# CPU's busy time (/proc/stat: user + system + irq + softirq) per request.
#
#   bench/ab/server.sh <dir A> <dir B> [rounds]
#
# Rounds alternate which build goes first. One line per run: build,
# workload, req/s, µs of server CPU per request, GET hit ratio, % of the run
# the server CPU was busy. Workloads (256 B values, ${SECS:-8} s, prefilled):
#
#   get-64x16 / get-256x1   GETs, 400k keys in 2G (all hit), conns x pipeline
#   mix10-64x16             10 % SETs
#   evict-set50             50 % SETs, 2M keys in 64M: every SET evicts
#   evict-ttl2s-set50       the same, every SET with a 2 s TTL
#   evict-ttlmix-set50      the same, half the clients' SETs with a 2 s TTL
set -euo pipefail
A=$(realpath "${1:?dir A}")/target/release
B=$(realpath "${2:?dir B}")/target/release
ROUNDS=${3:-3} SECS=${SECS:-8} SERVER_CPU=${SERVER_CPU:-0} LOAD_CPUS=${LOAD_CPUS:-1-3}
tmp=$(mktemp -d)
busy() { awk -v c="cpu$SERVER_CPU" '$1 == c {print $2 + $4 + $7 + $8}' /proc/stat; }
rate() { sed -nE 's/.*: ([0-9.]+) req\/s.*/\1/p' "$@"; }
WL=(
  "get-64x16 2G 400000 0 - 64 16"
  "get-256x1 2G 400000 0 - 256 1"
  "mix10-64x16 2G 400000 0.1 - 64 16"
  "evict-set50 64M 2000000 0.5 - 64 16"
  "evict-ttl2s-set50 64M 2000000 0.5 2s 64 16"
  "evict-ttlmix-set50 64M 2000000 0.5 mix 64 16"
)
one() {
  local v=$1 name=$2 cap=$3 keys=$4 w=$5 ttl=$6 c=$7 p=$8 bin srv b0 b1 r h q1 q2
  bin=${!v}
  # The zone in the environment: a build from before zones ignores it.
  OXICACHE_ZONE=a taskset -c "$SERVER_CPU" "$bin/oxicache-server" --token t --tcp-addr 127.0.0.1:4433 \
    --capacity "$cap" >/dev/null 2>&1 & srv=$!
  sleep 0.5
  local tt=() load=(taskset -c "$LOAD_CPUS" "$bin/oxicache-cli" --token t bench --batch 1
    --value-size 256 --keys "$keys" --write-ratio "$w" --seconds "$SECS" --pipeline "$p")
  [ "$ttl" = - ] || [ "$ttl" = mix ] || tt=(--ttl "$ttl")
  taskset -c "$LOAD_CPUS" "$bin/oxicache-cli" --token t bench --conns 64 --pipeline 16 --batch 16 \
    --value-size 256 --keys "$keys" --write-ratio 1 --seconds 3 "${tt[@]}" >/dev/null
  b0=$(busy)
  if [ "$ttl" = mix ]; then
    "${load[@]}" --conns $((c / 2)) >"$tmp/1" & q1=$!
    "${load[@]}" --conns $((c / 2)) --ttl 2s >"$tmp/2" & q2=$!
    wait $q1 $q2
    r=$(rate "$tmp/1" "$tmp/2" | paste -sd+ | bc) h=-
  else
    "${load[@]}" --conns "$c" "${tt[@]}" >"$tmp/1"
    r=$(rate "$tmp/1") h=$(sed -nE 's/.*hit ratio ([0-9.]+)%.*/\1/p' "$tmp/1")
  fi
  b1=$(busy)
  kill $srv; wait $srv 2>/dev/null || true
  awk -v v="$v" -v n="$name" -v r="$r" -v b=$((b1 - b0)) -v s="$SECS" -v h="$h" \
    -v hz="$(getconf CLK_TCK)" \
    'BEGIN { printf "%s %s %.0f %.3f %s %.0f\n", v, n, r, b / hz / s / r * 1e6, h, 100 * b / hz / s }'
}
for rd in $(seq "$ROUNDS"); do
  for wl in "${WL[@]}"; do
    # shellcheck disable=SC2086  # each workload is a list of fields
    if ((rd % 2)); then one A $wl; one B $wl; else one B $wl; one A $wl; fi
  done
done
rm -rf "$tmp"
