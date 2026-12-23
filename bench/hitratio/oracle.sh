#!/usr/bin/env bash
# Replay the Twitter traces libCacheSim publishes (`s3://cache-datasets`, in
# its `oracleGeneral` format): the clusters of twitter.sh, sampled to a tenth
# of their keys, from a bucket that is up when CMU's mirror is not. Run from
# the repo root; needs curl and zstd, and memcached and nc for `run`.
#
#   bench/hitratio/oracle.sh fetch <cluster> [requests]  # first <requests> (default 20M),
#                                                        # kept in bench/hitratio/traces/
#   bench/hitratio/oracle.sh stat <cluster>              # keys, footprint, compulsory misses
#   bench/hitratio/oracle.sh run <cluster> [MiB...]      # one line per backend per size
#
# The format records no operations: writes are replayed as GETs too. Its
# keys are 64-bit ids, not the originals (see src/format.rs).
set -euo pipefail
. bench/hitratio/common.sh
cmd=${1:?usage: oracle.sh fetch|stat|run <cluster> ...}
c=${2:?cluster: 1 to 54}
URL=https://cache-datasets.s3.amazonaws.com/cache_dataset_oracleGeneral/2020_twitter

case $cmd in
fetch)
  lines=${3:-20000000}
  from_oracle() { zstd -dc | $B from-oracle "$lines"; }
  fetch_prefix "$URL/cluster$c.oracleGeneral.sample10.zst" "$T/oracle-$c.$lines.zst" "$lines" from_oracle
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
