#!/usr/bin/env bash
# oxicache against memcached at the CPU ceiling: each server held to one CPU,
# each driven to saturation by its own max-load tool (`oxicache-cli bench`,
# memtier_benchmark), and both judged by the same measure: the server CPU's
# busy time in /proc/stat (user + system + irq + softirq, so loopback network
# work on that CPU counts) per completed request.
#
# Usage (from the repo root):
#   bench/memtier/compare.sh [rounds] [shapes...]     shapes are CONNSxPIPELINE, default 64x16 256x1
#
# Needs memcached and memtier_benchmark on PATH (or MEMCACHED, MEMTIER) and
# `cargo build --release -p oxicache-server -p oxicache-cli`. Environment:
#   SERVER_CPU (0)  LOAD_CPUS (every other CPU)  KEYS (400000)  VALUE (256)
#   SECS (8)  WRITE_PCT (0: GETs only)  PROTO (binary; memtier's memcache_* protocol)
#   MC_OPTS (extra memcached flags, e.g. -L)
#
# Each line: req/s, µs of the server CPU per request, TCP segments per
# request on loopback (both directions; how the driver packs requests into
# packets moves the server's kernel cost a lot), the GET hit ratio, and the
# share of the run the server CPU was busy (below 100 % the server was not
# the limit, and req/s says nothing about it). Both key
# spaces are prefilled, so GETs hit. Rounds alternate the servers.
set -euo pipefail
ROUNDS=${1:-3}; shift || true
SHAPES=${*:-64x16 256x1}
SERVER_CPU=${SERVER_CPU:-0}
LOAD_CPUS=${LOAD_CPUS:-$(seq -s, 0 $(($(nproc) - 1)) | tr ',' '\n' | grep -vx "$SERVER_CPU" | paste -sd,)}
KEYS=${KEYS:-400000} VALUE=${VALUE:-256} SECS=${SECS:-8} W=${WRITE_PCT:-0} PROTO=${PROTO:-binary}
OXI=target/release
MEMCACHED=${MEMCACHED:-memcached} MEMTIER=${MEMTIER:-memtier_benchmark}

busy() { awk -v c="cpu$SERVER_CPU" '$1 == c {print $2 + $4 + $7 + $8}' /proc/stat; }
segs() { awk '/^Tcp: [0-9]/{print $11}' /proc/net/snmp; }
on_load() { taskset -c "$LOAD_CPUS" "$@"; }

# run <name> <conns> <pipeline> <load command...>: the load command prints
# "<req/s> <hit ratio>".
report() {
  local name=$1 conns=$2 pipe=$3; shift 3
  local b0 g0 b1 g1 out
  b0=$(busy); g0=$(segs)
  out=$("$@")
  b1=$(busy); g1=$(segs)
  awk -v n="$name" -v c="$conns" -v p="$pipe" -v b=$((b1 - b0)) -v g=$((g1 - g0)) -v s="$SECS" \
      -v r="${out% *}" -v h="${out#* }" -v hz="$(getconf CLK_TCK)" 'BEGIN {
    printf "%-10s %4dx%-3d %9.0f req/s  %6.3f us/req  %5.3f segs/req  hits %s  busy %3.0f%%\n",
      n, c, p, r, b / hz / s / r * 1e6, g / s / r, h, 100 * b / hz / s }'
}

oxi() {
  local conns=$1 pipe=$2 S
  taskset -c "$SERVER_CPU" $OXI/oxicache-server --token t --tcp-addr 127.0.0.1:4433 \
    --capacity 2G >/dev/null 2>&1 & S=$!
  sleep 0.5
  on_load $OXI/oxicache-cli --token t bench --conns 64 --pipeline 16 --batch 16 \
    --value-size "$VALUE" --keys "$KEYS" --write-ratio 1 --seconds 4 >/dev/null
  load() {
    on_load $OXI/oxicache-cli --token t bench --conns "$conns" --pipeline "$pipe" --batch 1 \
      --value-size "$VALUE" --keys "$KEYS" --write-ratio "$(echo "$W / 100" | bc -l)" \
      --seconds "$SECS" | sed -E 's/.*: ([0-9.]+) req\/s.*hit ratio ([0-9.]+)%.*/\1 \2/' |
      # The bench's hit ratio is over all requests; memtier's over GETs.
      awk -v w="$W" '{printf "%s %.1f%%\n", $1, w < 100 ? $2 / (1 - w / 100) : 0}'
  }
  report oxicache "$conns" "$pipe" load
  kill $S; wait $S 2>/dev/null || true
}

mc() {
  local conns=$1 pipe=$2 S t c
  # shellcheck disable=SC2086  # MC_OPTS is a list of flags, split on purpose
  taskset -c "$SERVER_CPU" "$MEMCACHED" -u root -l 127.0.0.1 -p 11211 -m 2048 -t 1 ${MC_OPTS:-} \
    >/dev/null 2>&1 & S=$!
  sleep 0.5
  on_load "$MEMTIER" -s 127.0.0.1 -p 11211 -P "memcache_$PROTO" --ratio 1:0 --key-pattern P:P \
    --key-minimum 1 --key-maximum "$KEYS" -d "$VALUE" -t 1 -c 1 --pipeline 16 \
    --requests allkeys --hide-histogram >/dev/null 2>&1
  # Four threads when the connections split evenly, one connection each otherwise.
  if ((conns % 4 == 0)); then t=4 c=$((conns / 4)); else t=$conns c=1; fi
  load() {
    on_load "$MEMTIER" -s 127.0.0.1 -p 11211 -P "memcache_$PROTO" --ratio "$W:$((100 - W))" \
      --key-pattern R:R --distinct-client-seed --key-minimum 1 --key-maximum "$KEYS" -d "$VALUE" \
      -t "$t" -c "$c" --pipeline "$pipe" --test-time "$SECS" --hide-histogram 2>/dev/null |
      awk '/^Totals/ {printf "%s %.1f%%\n", $2, ($3 + $4 > 0) ? 100 * $3 / ($3 + $4) : 0}'
  }
  report memcached "$conns" "$pipe" load
  kill $S; wait $S 2>/dev/null || true
}

echo "# server on CPU $SERVER_CPU, load on $LOAD_CPUS; $KEYS keys, $VALUE B values, $W % SETs, ${SECS} s runs, memcached $PROTO protocol"
for r in $(seq "$ROUNDS"); do
  for shape in $SHAPES; do
    conns=${shape%x*} pipe=${shape#*x}
    if ((r % 2)); then oxi "$conns" "$pipe"; mc "$conns" "$pipe"; else mc "$conns" "$pipe"; oxi "$conns" "$pipe"; fi
  done
done
