#!/usr/bin/env bash
# Hit ratio of every server at the same memory limit. Run from the repo root,
# after build.sh:
#
#   bench/compare/hitrate.sh <out> synthetic [MiB] [workload...]
#   bench/compare/hitrate.sh <out> trace <format> <trace file> <MiB>...
#
# `synthetic` replays bench/hitratio's twelve key traces (4M requests of
# 200-byte values, after 800k to warm up; REQUESTS and WARM change that);
# `trace` a production trace fetched by one of its scripts, the first fifth
# as warm-up. Each line of <out>, which is appended to, is one server at one
# size; bench/compare/summary.py makes tables of it.
#
# Nothing here has a TTL: a replay compresses days into minutes, so none
# would expire when it should.
#
# Replays run side by side, LANES at a time (three per CPU, fewer if memory
# would not hold them), each held to RATE requests/s (40000): this measures
# what is kept, not how fast, and some servers' eviction runs on clocks a
# replay at full speed outruns (bench/hitratio/src/pace.rs). Valkey's go
# after the others', VALKEY_LANES at a time (one less than there are CPUs): a
# Valkey spins on a CPU of its own while it waits, and with one on each its
# client hardly gets a turn. SERVERS_RUN picks the servers.
set -euo pipefail
. bench/compare/servers.sh
usage() { sed -n '5,6s/^# *//p' "$0" >&2; exit 2; }
[ $# -ge 2 ] || usage
out=$1 mode=$2; shift 2
ALL="oxicache memcached valkey-lru valkey-lfu pogocache pelikan-merge pelikan-s3fifo"
SERVERS_RUN=${SERVERS_RUN:-$ALL lru}
export RATE=${RATE:-40000} MAX_VALUE=${MAX_VALUE:-1000000} D THREADS
LOGS=$(mktemp -d); export LOGS
trap 'rm -rf "$LOGS"' EXIT

# one <port> <server> <MiB> <workload> <requests> <warm-up> <bytes per object> <largest> [trace file]
one() {
  local port=$1 server=$2 mb=$3 w=$4 n=$5 warm=$6 object=$7 largest=$8 file=${9:-} name line mem="" backend addr
  name=${file:+$(basename "$file" .zst)}; name=${name:-$w}
  if [ "$server" = lru ]; then
    # Exact, and charged for keys and values alone.
    if [ -n "$file" ]; then backend=lrub addr=$((mb * 1048576))
    else backend=lru addr=$((mb * 1048576 / object)); fi
  else
    start "$server" "$mb" "$port" "$object" "$largest" || return 1
    backend=$proto addr=127.0.0.1:$port
    if [ "$server" = pogocache ]; then export PACE_PID=$pid PACE_LIMIT=$((mb * 1048576)); fi
  fi
  line=$({ if [ -n "$file" ]; then zstd -dc "$file"; fi; } |
    $HITRATIO "$backend" "$addr" "$w" "$n" "$warm" 2>"$LOGS/$port.err") || {
    echo "$name $mb $server failed: $(tail -3 "$LOGS/$port.err")" >&2
    [ "$server" = lru ] || stop
    return 1
  }
  if [ "$server" != lru ]; then
    mem=$(awk '/^VmRSS/{r=$2} /^VmHWM/{h=$2} END{printf "rss=%.0f peak=%.0f", r/1024, h/1024}' "/proc/$pid/status")
    stop
  fi
  echo "$name $mb $server $(cut -d' ' -f3- <<<"$line") refused=$(awk '/refused/{print $2}' "$LOGS/$port.err" | grep . || echo 0) $mem"
}
export -f one start stop answers pelikan_config
export HITRATIO

# lanes <MiB>: how many servers of that size to run at once.
lanes() {
  local cpu=$((3 * $(nproc))) free
  free=$(awk '/MemAvailable/{print int($2 / 1024)}' /proc/meminfo)
  free=$((free * 8 / 10 / ($1 * 5 / 4 + 500)))
  echo $((free < 1 ? 1 : free < cpu ? free : cpu))
}

port=${PORT:-20000}
# go <MiB>: run the jobs on stdin, everything of `one`'s but the port; none is
# larger than <MiB>.
go() {
  local n jobs v=${VALKEY_LANES:-$(($(nproc) > 1 ? $(nproc) - 1 : 1))}
  n=${LANES:-$(lanes "$1")}
  jobs=$(awk -v p="$port" '{print p + NR, $0}')
  run() { xargs -r -P "$1" -L 1 bash -c 'one "$@"' _ | tee -a "$out"; }
  { grep -v ' valkey-' <<<"$jobs" || true; } | run "$n"
  { grep ' valkey-' <<<"$jobs" || true; } | run $((n < v ? n : v))
}

case $mode in
synthetic)
  mb=${1:-32}; shift || true
  # A 200-byte value, and a key of 7 bytes or so.
  for w in ${*:-zipf onehit scan shift loop decay lfu burst burst2 queue turn busy}; do
    for s in $SERVERS_RUN; do
      echo "$s $mb $w ${REQUESTS:-4000000} ${WARM:-800000} 207 207"
    done
  done | go "$mb"
  ;;
trace)
  [ $# -ge 3 ] || usage
  fmt=$1 file=$2; shift 2
  lines=$(zstd -dc "$file" | wc -l)
  case $fmt in meta | wiki) lines=$((lines - 1)) ;; esac # the header
  stat=$(zstd -dc "$file" | $HITRATIO footprint "$fmt")
  echo "# $(basename "$file" .zst): $stat" | tee -a "$out"
  object=$(sed 's/.*mean_object_b=\([0-9]*\).*/\1/' <<<"$stat")
  # Twitter's sampled clusters hold small objects only.
  case $fmt in oracle) largest=${LARGEST:-100000} ;; *) largest=$MAX_VALUE ;; esac
  largest_mb=$(printf '%s\n' "$@" | sort -n | tail -1)
  for mb in "$@"; do
    for s in $SERVERS_RUN; do
      echo "$s $mb $fmt $((lines - lines / 5)) $((lines / 5)) $object $largest $file"
    done
  done | go "$largest_mb"
  ;;
*) usage ;;
esac
