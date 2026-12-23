# shellcheck shell=bash
# Sourced by run.sh, mem.sh, twitter.sh, meta.sh and wiki.sh (from the repo root): binaries
# and the oxicache + memcached pair every run starts and stops.
# shellcheck disable=SC2034  # used by the scripts that source this
B=bench/hitratio/target/release/hitratio
S=${OXI_BIN:-target/release/oxicache-server}

# start_servers <oxicache capacity> <memcached MiB>: sets $op and $mp.
start_servers() {
  OXICACHE_TOKEN=t OXICACHE_ZONE=a OXICACHE_TCP_ADDR=127.0.0.1:4433 OXICACHE_HTTP_ADDR=127.0.0.1:4434 \
    OXICACHE_CAPACITY=$1 $S >/dev/null 2>&1 & op=$!
  # shellcheck disable=SC2086  # MC_OPTS is a list of flags, split on purpose
  memcached -u root -l 127.0.0.1 -p 11211 -m "$2" -t 4 ${MC_OPTS:-} & mp=$!
  sleep 0.5
}

stop_servers() {
  kill "$op" "$mp"; wait "$op" "$mp" 2>/dev/null || true
}

# items_held: sets $io and $im, the items oxicache and memcached hold now.
items_held() {
  io=$(curl -s -H 'Authorization: Bearer t' 127.0.0.1:4434/metrics | awk '/^oxicache_items/{print $2}')
  im=$(printf 'stats\r\nquit\r\n' | nc -q1 127.0.0.1 11211 | awk '/curr_items/{print $3+0}')
}

# Production traces (twitter.sh, meta.sh, wiki.sh) are kept zstd-compressed
# here, as <name>.<lines>.zst.
T=bench/hitratio/traces

# fetch_prefix <url> <out> <lines> <decompressor...>: stream <url> through
# the decompressor and keep its first <lines> lines in <out>, recompressed.
fetch_prefix() {
  local url=$1 out=$2 lines=$3; shift 3
  mkdir -p "$T"
  # `head` closes the pipe once it has its lines; curl and the decompressor
  # then stop on SIGPIPE, which is the expected end, not a failure (their
  # messages for it are dropped). A download that fails shows as too few lines.
  set +o pipefail
  curl -sL "$url" | "$@" 2>/dev/null | head -n "$lines" | zstd -q -T0 -f -o "$out"
  set -o pipefail
  local got
  got=$(zstd -dc "$out" | wc -l)
  echo "$out: $got lines"
  [ "$got" -gt 1 ] || { echo "download failed" >&2; rm -f "$out"; exit 1; }
}

# find_trace <name>: sets $f, the fetched trace <name>.<lines>.zst, or exits.
find_trace() {
  # shellcheck disable=SC2010  # our own names: <name>.<lines>.zst
  f=$(ls -1 "$T/$1".*.zst 2>/dev/null | grep -v '\.sample\.' | head -1 || true)
  [ -n "$f" ] || { echo "no trace $1 in $T; fetch it first" >&2; exit 1; }
}

# trace_run <format> <file> [MiB...]: replay a fetched trace against
# oxicache, memcached, oxicache's engine in-process and the byte LRU, at
# each cache size. The first fifth of the lines is warm-up unless WARM and
# REQUESTS (both in lines) say otherwise.
trace_run() {
  local fmt=$1 file=$2; shift 2
  local sizes=${*:-64 256 1024} lines warm n shards mb bytes pids
  lines=$(zstd -dc "$file" | wc -l)
  [ "$fmt" = twitter ] || [ "$fmt" = oracle ] || lines=$((lines - 1)) # the header
  warm=${WARM:-$((lines / 5))}
  n=${REQUESTS:-$((lines - warm))}
  shards=$(nproc)
  echo "# $fmt: $file, $warm warm-up + $n measured lines, fill on miss: ${FILL:-1}, max value: ${MAX_VALUE:-none}"
  for mb in $sizes; do
    bytes=$((mb * 1048576))
    echo "## $mb MiB"
    start_servers "${mb}M" "$mb"
    pids=()
    zstd -dc "$file" | $B oxi 127.0.0.1:4433 "$fmt" "$n" "$warm" & pids+=($!)
    zstd -dc "$file" | $B mc 127.0.0.1:11211 "$fmt" "$n" "$warm" & pids+=($!)
    zstd -dc "$file" | $B lib "$bytes/$shards" "$fmt" "$n" "$warm" & pids+=($!)
    if [ "${LRU:-1}" != 0 ]; then
      zstd -dc "$file" | $B lrub "$bytes" "$fmt" "$n" "$warm" & pids+=($!)
    fi
    wait "${pids[@]}"
    items_held
    echo "items held: oxicache ${io:-?}, memcached ${im:-?}; rss MiB: oxicache $(( $(ps -o rss= "$op") / 1024 )), memcached $(( $(ps -o rss= "$mp") / 1024 ))"
    stop_servers
  done
}
