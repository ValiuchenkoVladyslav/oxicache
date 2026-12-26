#!/usr/bin/env bash
# Replay traces libCacheSim publishes (`s3://cache-datasets`, in its
# `oracleGeneral` format): Twitter's, which are the clusters of twitter.sh,
# sampled to a tenth of their keys, from a bucket that is up when CMU's mirror
# is not; Meta's CDN; and Tencent's photo store. Run from the repo root; needs
# curl and zstd, and memcached and nc for `run`.
#
#   bench/hitratio/oracle.sh fetch <trace> [requests]  # first <requests> (default 20M),
#                                                      # kept in bench/hitratio/traces/
#   bench/hitratio/oracle.sh stat <trace>              # keys, footprint, compulsory misses
#   bench/hitratio/oracle.sh run <trace> [MiB...]      # one line per backend per size
#
# <trace> is a cluster of Twitter's (1 to 54), cdn-reag, cdn-rnha, cdn-rprn,
# photo-1 or photo-2.
#
# The format records no operations: writes are replayed as GETs too. Its
# keys are 64-bit ids, not the originals (see src/format.rs).
set -euo pipefail
. bench/hitratio/common.sh
cmd=${1:?usage: oracle.sh fetch|stat|run <trace> ...}
c=${2:?trace: 1 to 54, cdn-<region> or photo-<n>}
URL=https://cache-datasets.s3.amazonaws.com/cache_dataset_oracleGeneral
case $c in
[1-9] | [1-4][0-9] | 5[0-4]) url="$URL/2020_twitter/cluster$c.oracleGeneral.sample10.zst" ;;
cdn-reag | cdn-rnha | cdn-rprn) url="$URL/2022_metaCDN/meta_${c#cdn-}.oracleGeneral.zst" ;;
photo-[12]) url="$URL/2018_tencentPhoto/tencent_photo${c#photo-}.oracleGeneral.zst" ;;
*) echo "unknown trace $c (1 to 54, cdn-<region>, photo-<n>)" >&2; exit 2 ;;
esac

case $cmd in
fetch)
  lines=${3:-20000000}
  from_oracle() { zstd -dc | $B from-oracle "$lines"; }
  fetch_prefix "$url" "$T/oracle-$c.$lines.zst" "$lines" from_oracle
  ;;
stat)
  find_trace "oracle-$c"
  zstd -dc "$f" | $B footprint oracle
  ;;
run)
  find_trace "oracle-$c"
  shift 2
  trace_run oracle "$f" "$@"
  ;;
*)
  echo "unknown command $cmd (fetch, stat or run)" >&2; exit 2
  ;;
esac
