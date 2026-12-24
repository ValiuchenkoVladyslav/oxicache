#!/usr/bin/env bash
# The worst traffic there is for a cache, against oxicache and memcached, with
# their memory and CPU time watched. Run from the repo root, after
# `bench/compare/build.sh memcached oxicache`, on a machine doing nothing else:
#
#   bench/compare/hard.sh <out> [rounds] [pattern...]     default: 2 rounds of all, 4 min
#
# One server at a time gets every pattern of bench/compare/load/src/hard.rs in
# turn, and then all of them again, without a restart. Lines are appended to
# <out>, one per pattern and round, and one for whatever a server failed at:
# a wrong answer, memory over its limit, a leak. bench/compare/summary.py makes
# tables of them. The exit status is 1 if oxicache failed at anything, and that
# of the others is in <out> alone.
#
# MB (128) is the memory limit and SCALE (1) how much is written; leaks too
# small for two rounds take more of them. SERVERS_RUN picks the servers.
set -euo pipefail
. bench/compare/servers.sh
out=${1:?usage: hard.sh <out> [rounds] [pattern...]} rounds=${2:-2}
shift $(($# < 2 ? $# : 2))
MB=${MB:-128} PORT=${PORT:-24000} SCALE=${SCALE:-1}
read -ra servers <<<"${SERVERS_RUN:-oxicache memcached}"
LOGS=$(mktemp -d)
pid=
trap '[ -z "$pid" ] || stop; rm -rf "$LOGS"' EXIT

status=0
for server in "${servers[@]}"; do
  PORT=$((PORT + 1))
  start "$server" "$MB" "$PORT"
  "$(dirname "$LOAD")/hard" "$proto" "127.0.0.1:$PORT" --pid "$pid" --limit "$MB" \
    --rounds "$rounds" --scale "$SCALE" "$@" |
    while read -r what rest; do echo "$what $server $rest"; done | tee -a "$out" || {
    [ "$server" != oxicache ] || status=1
    kill -0 "$pid" 2>/dev/null || echo "FAIL $server it is gone" | tee -a "$out"
  }
  stop
done
exit $status
