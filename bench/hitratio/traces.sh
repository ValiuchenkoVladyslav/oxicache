#!/usr/bin/env bash
# Fetch the traces of traces.txt, those `hitratio check traces` replays, into
# bench/hitratio/traces/, and make sure each is the one its hit ratios were
# measured with. What is there already is only looked at. Run from the repo
# root, with bench/hitratio built; needs curl and zstd.
#
#   bench/hitratio/traces.sh
#
# A trace new in the list gets its checksum from here: it says what it found.
set -euo pipefail
. bench/hitratio/common.sh

# one <name> <requests> <sha256>: <name> is <script>-<its trace>.
one() {
  local name=$1 requests=$2 want=$3 file got try
  file="$T/$name.$requests.zst"
  for try in 1 2 3; do
    if [ ! -f "$file" ]; then
      # Too few lines, or none, show in the checksum.
      "bench/hitratio/${name%%-*}.sh" fetch "${name#*-}" "$requests" >/dev/null 2>&1 || true
    fi
    got=$( (zstd -dcq "$file" 2>/dev/null || true) | sha256sum | cut -d' ' -f1)
    if [ "$got" = "$want" ]; then
      echo "$name: ok"
      return
    fi
    # Not what was asked for, so nothing to keep.
    rm -f "$file"
    sleep $((try * 5))
  done
  echo "$name: the first $requests requests have the checksum $got, not $want" >&2
  return 1
}
export -f one fetch_prefix
export T

grep -v '^#' bench/hitratio/traces.txt | xargs -P 6 -L 1 bash -euo pipefail -c 'one "$@"' one
