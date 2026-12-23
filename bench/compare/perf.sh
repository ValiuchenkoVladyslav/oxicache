#!/usr/bin/env bash
# Throughput, CPU per request and latency of every server. Run from the repo
# root, after build.sh, on a machine doing nothing else:
#
#   bench/compare/perf.sh <out> [rounds]      default: 5 rounds, about 4 min each
#
# Every server gets as many threads as there are CPUs, and so does the one
# load generator that drives them all (bench/compare/load): they share the
# machine, so req/s is what server and generator do together, and what tells
# servers apart is `server_us`, the server process's CPU per request, and
# `machine_us`, everybody's, which has the kernel's network work and the
# generator in it. Rounds start with a different server each. Each line of
# <out>, which is appended to, is one server in one shape;
# bench/compare/summary.py makes tables of it. SECS (2) is the time measured
# per line; SERVERS_RUN picks the servers.
set -euo pipefail
. bench/compare/servers.sh
out=${1:?usage: perf.sh <out> [rounds]} rounds=${2:-5}
SECS=${SECS:-2} PORT=${PORT:-21000}
read -ra servers <<<"${SERVERS_RUN:-oxicache memcached valkey-lru pogocache pelikan-merge}"
LOGS=$(mktemp -d)
pid=
trap '[ -z "$pid" ] || stop; rm -rf "$LOGS"' EXIT

load() { "$LOAD" "$proto" "127.0.0.1:$PORT" --pid "$pid" --threads "$THREADS" "$@"; }

# shape <name> <load options...>
shape() {
  local name=$1; shift
  echo "$name $server $(load --secs "$SECS" --warmup 0.7 "$@" || echo failed)" | tee -a "$out"
}

begin() { # <MiB> <value> <keys>
  PORT=$((PORT + 1)) # the last one's connections are in TIME_WAIT
  start "$server" "$1" "$PORT" $((14 + $2)) $((14 + $2))
  load --fill --value "$2" --keys "$3"
}

for r in $(seq 0 $((rounds - 1))); do
  for i in "${!servers[@]}"; do
    server=${servers[(i + r) % ${#servers[@]}]}
    # Everything fits: 400k keys.
    begin 1024 256 400000
    shape get-pipelined --conns 64 --pipeline 16
    shape set30-pipelined --conns 64 --pipeline 16 --writes 30
    shape zipf-pipelined --conns 64 --pipeline 16 --writes 10 --zipf 0.99
    shape get-single --conns 256
    shape set10-single --conns 256 --writes 10
    shape multiget16 --conns 64 --batch 16
    shape paced --conns 64 --writes 10 --rate "${PACED:-40000}"
    stop
    begin 1024 1024 400000
    shape get-1k-pipelined --conns 64 --pipeline 16 --value 1024
    stop
    # About 1.1 GB of keys and values for 256 MiB: full, and evicting.
    begin 256 256 4000000
    shape evicting --conns 64 --pipeline 16 --writes 30 --keys 4000000
    stop
  done
done
