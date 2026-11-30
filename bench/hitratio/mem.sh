#!/usr/bin/env bash
# Usage: bench/hitratio/mem.sh [MiB] [value sizes...]   (from the repo root)
# Fills oxicache and memcached, each given the same memory limit, with
# unique keys until they evict, then reports resident items and process RSS
# per item. Values are strings; oxicache stores them MessagePack-encoded (+1..5
# bytes), memcached raw.
set -euo pipefail
MB=${1:-256}; shift || true
SIZES=${*:-16 100 200 500 1000 4000}
B=bench/hitratio/target/release/hitratio
S=${OXI_BIN:-target/release/oxicache-server}
for v in $SIZES; do
  n=$(( MB * 1048576 * 3 / (v + 40) ))
  OXICACHE_TOKEN=t OXICACHE_TCP_ADDR=127.0.0.1:4433 OXICACHE_HTTP_ADDR=127.0.0.1:4434 OXICACHE_CAPACITY=${MB}M $S >/dev/null 2>&1 & op=$!
  memcached -u root -l 127.0.0.1 -p 11211 -m "$MB" -t 4 & mp=$!
  sleep 0.5; r0o=$(ps -o rss= $op); r0m=$(ps -o rss= $mp)
  VALUE_LEN=$v $B oxi 127.0.0.1:4433 fill $n 0 >/dev/null & VALUE_LEN=$v $B mc 127.0.0.1:11211 fill $n 0 >/dev/null & wait %3 %4
  io=$(curl -s -H 'Authorization: Bearer t' 127.0.0.1:4434/metrics | awk '/^oxicache_items/{print $2}')
  im=$(printf 'stats\r\nquit\r\n' | nc -q1 127.0.0.1 11211 | awk '/curr_items/{print $3+0}')
  ro=$(ps -o rss= $op); rm_=$(ps -o rss= $mp)
  printf "value %5d B | oxicache %8d items %6.1f B/item rss %4d MiB | memcached %8d items %6.1f B/item rss %4d MiB\n" \
    $v $io $(echo "($ro-$r0o)*1024/$io" | bc -l) $((ro/1024)) $im $(echo "($rm_-$r0m)*1024/$im" | bc -l) $((rm_/1024))
  kill $op $mp; wait $op $mp 2>/dev/null || true
done
