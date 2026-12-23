# shellcheck shell=bash
# Sourced by build.sh, perf.sh and hitrate.sh (from the repo root): how each
# server is started. All get the same memory limit and as many threads as
# the machine has CPUs, and are otherwise as they come, but for what is
# commented below.
# shellcheck disable=SC2034  # used by the scripts that source this
D=${SERVERS:-bench/compare/servers}
LOAD=bench/compare/load/target/release/load
HITRATIO=bench/hitratio/target/release/hitratio
THREADS=${THREADS:-$(nproc)}

# start <server> <MiB> <port> [mean bytes per object] [largest object]: sets $pid and $proto
# (what hitratio and load call its protocol), and waits until it answers.
# Valkey is `valkey-lru` or `valkey-lfu`, Pelikan `pelikan-merge` (Segcache's
# own eviction, its default) or `pelikan-s3fifo`.
start() {
  local server=$1 mb=$2 port=$3 object=${4:-270} largest=${5:-1048576} log
  log=${LOGS:-$D}/$server.$port.out
  # A server already there would answer for this one.
  if answers "$port"; then echo "port $port is taken" >&2; return 1; fi
  proto=mc
  case $server in
  oxicache)
    proto=oxi
    ${OXI_BIN:-target/release/oxicache-server} --token t --zone a --tcp-addr "127.0.0.1:$port" \
      --capacity "${mb}M" >"$log" 2>&1 & ;;
  memcached)
    "$D/memcached/memcached" -u root -l 127.0.0.1 -p "$port" -m "$mb" -t "$THREADS" \
      -c 4096 >"$log" 2>&1 & ;;
  pogocache)
    "$D/pogocache/pogocache" -p "$port" --threads "$THREADS" --maxmemory "${mb}M" \
      --maxconns 4096 >"$log" 2>&1 & ;;
  valkey-*)
    proto=resp
    # A cache: no snapshots, and eviction, which is off by default.
    "$D/valkey/src/valkey-server" --bind 127.0.0.1 --port "$port" --save "" --appendonly no \
      --io-threads "$THREADS" --maxmemory "${mb}mb" --maxmemory-policy "allkeys-${server#*-}" \
      >"$log" 2>&1 & ;;
  pelikan-*)
    pelikan_config "$mb" "$port" "$object" "$largest" "${server#*-}" >"$log.toml"
    "$D/pelikan/target/release/pelikan-segcache" "$log.toml" >"$log" 2>&1 & ;;
  *) echo "unknown server $server" >&2; return 2 ;;
  esac
  pid=$!
  local i
  for i in $(seq 200); do
    sleep 0.05
    kill -0 "$pid" 2>/dev/null || break
    if answers "$port"; then return; fi
  done
  echo "$server did not start; see $log" >&2
  return 1
}

answers() { (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null; }

stop() {
  kill -9 "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
}

# Pelikan's hash table does not grow and is not part of `heap_size`. It gets
# the fewest slots (8 bytes each) that index what fits beside it at a load of
# 0.9, and is taken off the limit, which the others get whole. A segment is
# the least it evicts from, so a small cache does better with small ones, as
# long as the largest object fits in one.
pelikan_config() {
  local bytes=$(($1 * 1048576)) port=$2 object=$(($3 + 10)) largest=$4 eviction power=10 segment
  while [ $(((9 << power) / 10 * object)) -lt $((bytes - (8 << power))) ]; do power=$((power + 1)); done
  segment=${PELIKAN_SEGMENT:-$((largest < 200000 ? 262144 : 1048576))}
  case $5 in merge) eviction=Merge ;; s3fifo) eviction=S3Fifo ;; *) return 2 ;; esac
  cat <<T
[admin]
host = "127.0.0.1"
port = "$((port + 10000))"
http_enabled = false
[server]
host = "127.0.0.1"
port = "$port"
[worker]
threads = $THREADS
[seg]
hash_power = $power
heap_size = $(((bytes - (8 << power)) / segment * segment))
segment_size = $segment
eviction = "$eviction"
[time]
time_type = "Memcache"
[debug]
log_level = "warn"
T
}
