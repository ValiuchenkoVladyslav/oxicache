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
FULL=https://ftp.pdl.cmu.edu/pub/datasets/twemcacheWorkload/open_source
SAMPLE=https://raw.githubusercontent.com/twitter/cache-trace/master/samples/2020Mar
cmd=${1:?usage: twitter.sh fetch|stat|run <cluster> ...}
c=${2:?cluster number}

# trace: sets $f, the fetched trace of cluster $c, or exits.
trace() {
  if [ "${TW_SOURCE:-}" = sample ]; then
    f="$T/cluster$c.sample.zst"
    [ -f "$f" ] || { echo "no sample for cluster $c; fetch it first" >&2; exit 1; }
  else
    find_trace "cluster$c"
  fi
}

case $cmd in
fetch)
  if [ "${TW_SOURCE:-}" = sample ]; then
    mkdir -p "$T"
    out="$T/cluster$c.sample.zst"
    curl -sSfL "$SAMPLE/$(printf 'cluster%03d' "$c")" | zstd -q -f -o "$out"
    echo "$out: $(zstd -dc "$out" | wc -l) lines"
  else
    lines=${3:-50000000}
    fetch_prefix "$FULL/cluster$c.sort.zst" "$T/cluster$c.$lines.zst" "$lines" zstd -dc
  fi
  ;;
stat)
  trace
  zstd -dc "$f" | $B footprint twitter
  ;;
run)
  trace
  shift 2
  trace_run twitter "$f" "$@"
  ;;
*)
  echo "unknown command $cmd (fetch, stat or run)" >&2; exit 2
  ;;
esac
