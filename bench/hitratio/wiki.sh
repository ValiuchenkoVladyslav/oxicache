#!/usr/bin/env bash
# Replay Wikimedia's CDN traces (2019, analytics.wikimedia.org/published/
# datasets/caching) against oxicache, memcached, oxicache's engine in-process
# and an exact byte-bounded LRU. Run from the repo root; needs curl, gzip,
# zstd, memcached, nc.
#
#   bench/hitratio/wiki.sh fetch <trace> [lines]  # first <lines> requests (default 20M),
#                                                 # kept zstd-compressed in bench/hitratio/traces/
#   bench/hitratio/wiki.sh stat <trace>           # requests, keys, footprint, compulsory misses
#   bench/hitratio/wiki.sh run <trace> [MiB...]   # one line per backend per size
#
# <trace> is upload-0 .. upload-20 (images, one day each, ~1.5 GB gzipped,
# ~150M requests, 44 KB per request on average) or text-0 .. text-20 (pages,
# ~100 MB gzipped, ~11M requests). Every request is a GET of an object; a
# miss is filled with the response's size.
#
# Values over MAX_VALUE (default 1000000 bytes, under memcached's 1 MiB item
# limit) are refused by every backend, so that memcached is not the only one
# to drop them. Raising it past 1 MiB needs MC_OPTS="-I <size>". The traces
# move a lot of bytes: a run over TCP sends every hit's value back.
set -euo pipefail
. bench/hitratio/common.sh
WM=https://analytics.wikimedia.org/published/datasets/caching/2019
export MAX_VALUE=${MAX_VALUE:-1000000}
cmd=${1:?usage: wiki.sh fetch|stat|run <trace> ...}
t=${2:?trace: upload-N or text-N}

case $t in
upload-[0-9] | upload-1[0-9] | upload-20) url="$WM/upload/cache-u-$(printf %02d "${t#upload-}").gz" ;;
text-[0-9] | text-1[0-9] | text-20) url="$WM/text/cache-t-$(printf %02d "${t#text-}").gz" ;;
*) echo "unknown trace $t (upload-N or text-N, N from 0 to 20)" >&2; exit 2 ;;
esac

case $cmd in
fetch)
  lines=${3:-20000000}
  # One more line than asked: the header.
  fetch_prefix "$url" "$T/wiki-$t.$lines.zst" "$((lines + 1))" gzip -dc
  ;;
stat)
  find_trace "wiki-$t"
  zstd -dc "$f" | $B footprint wiki
  ;;
run)
  find_trace "wiki-$t"
  shift 2
  trace_run wiki "$f" "${@:-256 1024 4096}"
  ;;
*)
  echo "unknown command $cmd (fetch, stat or run)" >&2; exit 2
  ;;
esac
