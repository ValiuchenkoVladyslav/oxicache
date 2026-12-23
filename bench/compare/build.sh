#!/usr/bin/env bash
# Fetch and build the servers compared, at the versions pinned here, and the
# two programs that drive them. Run from the repo root:
#
#   bench/compare/build.sh [server...]     default: all of them
#
# Everything goes to bench/compare/servers/ (ignored by git; SERVERS moves
# it); a checkout already at the pinned version is kept. Each server is
# built as its own documentation says to. Needs git, a C compiler, make,
# autoconf, libevent's headers, protoc (Pelikan) and Rust.
set -euo pipefail
. bench/compare/servers.sh
MEMCACHED=1.6.47
VALKEY=9.2.2
POGOCACHE=1.3.2
PELIKAN=cb2b7c0c4c5dc76f349736f1dfb20a8e5119dee8 # main, 2026-09-01; no release since the concurrent engine

mkdir -p "$D"

# checkout <name> <url> <tag or commit> [patch]
checkout() {
  if [ "$(cat "$D/$1/.pinned" 2>/dev/null)" = "$3" ]; then return; fi
  rm -rf "${D:?}/$1"
  git init -q "$D/$1"
  git -C "$D/$1" fetch -q --depth 1 "$2" "$3"
  git -C "$D/$1" -c advice.detachedHead=false checkout -q FETCH_HEAD
  if [ $# -gt 3 ]; then patch -d "$D/$1" -p1 <"$4"; fi
}

build() {
  case $1 in
  memcached)
    checkout memcached https://github.com/memcached/memcached "refs/tags/$MEMCACHED"
    (cd "$D/memcached" && { [ -x configure ] || ./autogen.sh; } && ./configure && make -j"$THREADS")
    echo "refs/tags/$MEMCACHED" >"$D/memcached/.pinned" ;;
  valkey)
    checkout valkey https://github.com/valkey-io/valkey "refs/tags/$VALKEY"
    make -C "$D/valkey" -j"$THREADS"
    echo "refs/tags/$VALKEY" >"$D/valkey/.pinned" ;;
  pogocache)
    checkout pogocache https://github.com/tidwall/pogocache "refs/tags/$POGOCACHE"
    make -C "$D/pogocache"
    echo "refs/tags/$POGOCACHE" >"$D/pogocache/.pinned" ;;
  pelikan)
    checkout pelikan https://github.com/pelikan-io/pelikan "$PELIKAN" bench/compare/pelikan-nodelay.patch
    (cd "$D/pelikan" && cargo build --release --locked -p pelikan-segcache)
    echo "$PELIKAN" >"$D/pelikan/.pinned" ;;
  oxicache)
    cargo build --release -p oxicache-server
    (cd bench/hitratio && cargo build --release)
    (cd bench/compare/load && cargo build --release) ;;
  *) echo "unknown server $1" >&2; exit 2 ;;
  esac
}

for s in ${*:-memcached valkey pogocache pelikan oxicache}; do
  echo "== $s"
  build "$s" >"$D/$s.log" 2>&1 || { tail -20 "$D/$s.log" >&2; echo "$s: see $D/$s.log" >&2; exit 1; }
done
