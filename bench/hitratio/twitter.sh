#!/usr/bin/env bash
# Replay Twitter's production cache traces (github.com/twitter/cache-trace)
# against oxicache, memcached, oxicache's engine in-process and an exact
# byte-bounded LRU. Run from the repo root; needs curl, zstd, memcached, nc.
#
#   bench/hitratio/twitter.sh fetch <cluster> [lines]  # first <lines> requests (default 50M),
#                                                      # kept zstd-compressed in bench/hitratio/traces/
#   bench/hitratio/twitter.sh stat <cluster>           # requests, keys, footprint, compulsory misses
#   bench/hitratio/twitter.sh run <cluster> [MiB...]   # one line per backend per size
#
# <cluster> is the number (52, 17, ...). With TW_SOURCE=sample, `fetch` takes
# the 1M-request sample in the trace repository instead (small: a smoke test).
# `run` takes the first fifth of the file as warm-up unless WARM and REQUESTS
# say otherwise; FILL=0 applies only the trace's own writes; LRU=0 skips the
# LRU; MC_OPTS is passed to memcached (e.g. `-I 4m` for values over 1 MiB).
set -euo pipefail
. bench/hitratio/common.sh
T=bench/hitratio/traces
FULL=https://ftp.pdl.cmu.edu/pub/datasets/twemcacheWorkload/open_source
SAMPLE=https://raw.githubusercontent.com/twitter/cache-trace/master/samples/2020Mar
cmd=${1:?usage: twitter.sh fetch|stat|run <cluster> ...}
c=${2:?cluster number}
mkdir -p "$T"

file() {
  if [ "${TW_SOURCE:-}" = sample ]; then echo "$T/cluster$c.sample.zst"; else
    # shellcheck disable=SC2010  # our own names: cluster<N>.<lines>.zst
    ls -1 "$T"/cluster"$c".*.zst 2>/dev/null | grep -v sample | head -1 || true; fi
}

case $cmd in
fetch)
  if [ "${TW_SOURCE:-}" = sample ]; then
    out="$T/cluster$c.sample.zst"
    curl -sSfL "$SAMPLE/$(printf 'cluster%03d' "$c")" | zstd -q -f -o "$out"
  else
    lines=${3:-50000000}
    out="$T/cluster$c.$lines.zst"
    # `head` closes the pipe once it has its lines; curl and zstd then stop
    # on SIGPIPE, which is the expected end, not a failure (curl's message
    # for it is dropped). A download that fails shows as too few requests.
    set +o pipefail
    curl -sL "$FULL/cluster$c.sort.zst" | zstd -dc 2>/dev/null | head -n "$lines" | zstd -q -T0 -f -o "$out"
    set -o pipefail
  fi
  got=$(zstd -dc "$out" | wc -l)
  echo "$out: $got requests"
  [ "$got" -gt 0 ] || { echo "download failed" >&2; rm -f "$out"; exit 1; }
  ;;
stat)
  f=$(file); [ -n "$f" ] || { echo "no trace for cluster $c; fetch it first" >&2; exit 1; }
  zstd -dc "$f" | $B footprint
  ;;
run)
  f=$(file); [ -n "$f" ] || { echo "no trace for cluster $c; fetch it first" >&2; exit 1; }
  shift 2
  SIZES=${*:-64 256 1024}
  L=$(zstd -dc "$f" | wc -l)
  W=${WARM:-$((L / 5))}
  N=${REQUESTS:-$((L - W))}
  SHARDS=$(nproc)
  echo "# cluster $c: $f, $W warm-up + $N measured requests, fill on miss: ${FILL:-1}"
  for mb in $SIZES; do
    bytes=$((mb * 1048576))
    echo "## $mb MiB"
    start_servers "${mb}M" "$mb"
    pids=()
    zstd -dc "$f" | $B oxi 127.0.0.1:4433 trace "$N" "$W" & pids+=($!)
    zstd -dc "$f" | $B mc 127.0.0.1:11211 trace "$N" "$W" & pids+=($!)
    zstd -dc "$f" | $B lib "$bytes/$SHARDS" trace "$N" "$W" & pids+=($!)
    if [ "${LRU:-1}" != 0 ]; then
      zstd -dc "$f" | $B lrub "$bytes" trace "$N" "$W" & pids+=($!)
    fi
    wait "${pids[@]}"
    io=$(curl -s -H 'Authorization: Bearer t' 127.0.0.1:4434/metrics | awk '/^oxicache_items/{print $2}')
    im=$(printf 'stats\r\nquit\r\n' | nc -q1 127.0.0.1 11211 | awk '/curr_items/{print $3+0}')
    echo "items held: oxicache ${io:-?}, memcached ${im:-?}; rss MiB: oxicache $(( $(ps -o rss= $op) / 1024 )), memcached $(( $(ps -o rss= $mp) / 1024 ))"
    stop_servers
  done
  ;;
*)
  echo "unknown command $cmd (fetch, stat or run)" >&2; exit 2
  ;;
esac
