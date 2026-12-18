# shellcheck shell=bash
# Sourced by run.sh, mem.sh and twitter.sh (from the repo root): binaries
# and the oxicache + memcached pair every run starts and stops.
# shellcheck disable=SC2034  # used by the scripts that source this
B=bench/hitratio/target/release/hitratio
S=${OXI_BIN:-target/release/oxicache-server}

# start_servers <oxicache capacity> <memcached MiB>: sets $op and $mp.
start_servers() {
  OXICACHE_TOKEN=t OXICACHE_TCP_ADDR=127.0.0.1:4433 OXICACHE_HTTP_ADDR=127.0.0.1:4434 \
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
