#!/usr/bin/env bash
# Replay Meta's production memcache and KV cache traces (published with
# CacheLib, s3://cachelib-workload-sharing/pub) against oxicache, memcached,
# oxicache's engine in-process and an exact byte-bounded LRU. Run from the
# repo root; needs curl, zstd, memcached, nc.
#
#   bench/hitratio/meta.sh fetch <trace> [lines]  # first <lines> rows (default 20M),
#                                                 # kept zstd-compressed in bench/hitratio/traces/
#   bench/hitratio/meta.sh stat <trace>           # requests, keys, footprint, compulsory and
#                                                 # production miss ratios
#   bench/hitratio/meta.sh run <trace> [MiB...]   # one line per backend per size
#
# <trace> is one of
#   mc-1 .. mc-5          memcache, 2024-08-01 .. 05 (one day each, ~3.9 GB)
#   kv-202401-1 .. 5      KV cache, January 2024 (~10.5 GB each)
#   kv-202210-1 .. 5      KV cache, October 2022 (~6.7 GB)
#   kv-202206-1 .. 5      KV cache, June 2022 (~4.8 GB)
#   flat-1 .. 4           KV cache, December 2023 (25-30 GB)
# A row can stand for several requests (`op_count`): lines count rows. The
# traces are sampled by key, so their footprint is a fraction of the
# production cache's. `run` takes the first fifth of the rows as warm-up
# unless WARM and REQUESTS say otherwise; FILL=0 applies only the trace's own
# writes; LRU=0 skips the LRU; MAX_VALUE caps the value size for every
# backend; MC_OPTS is passed to memcached.
set -euo pipefail
. bench/hitratio/common.sh
S3=https://cachelib-workload-sharing.s3.amazonaws.com/pub
cmd=${1:?usage: meta.sh fetch|stat|run <trace> ...}
t=${2:?trace: mc-N, kv-YYYYMM-N or flat-N}

case $t in
mc-[1-5]) url="$S3/memcache/08_07_2024-Intel/2024-08-0${t#mc-}.csv" ;;
kv-202206-[1-5] | kv-202210-[1-5] | kv-202401-[1-5])
  m=${t#kv-}
  url="$S3/kvcache/${m%-*}/kvcache_traces_${m#*-}.csv"
  ;;
flat-[1-4]) url="$S3/kvcache/Flat_202312/flat_kvcache_0${t#flat-}.csv" ;;
*) echo "unknown trace $t (mc-N, kv-YYYYMM-N, flat-N)" >&2; exit 2 ;;
esac

case $cmd in
fetch)
  lines=${3:-20000000}
  # One more line than asked: the header.
  fetch_prefix "$url" "$T/meta-$t.$lines.zst" "$((lines + 1))" cat
  ;;
stat)
  find_trace "meta-$t"
  zstd -dc "$f" | $B footprint meta
  ;;
run)
  find_trace "meta-$t"
  shift 2
  trace_run meta "$f" "$@"
  ;;
*)
  echo "unknown command $cmd (fetch, stat or run)" >&2; exit 2
  ;;
esac
