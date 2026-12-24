#!/usr/bin/env bash
# The engine's write path, two builds (bench/ab/build.sh) compared:
#
#   bench/ab/engine.sh <dir A> <dir B> [rounds] [scenarios...]
#
# Instructions per op from callgrind (the measured loop only; deterministic
# up to the hash seed), then wall time per op, min / median of <rounds>
# (default 21) runs pinned to CPU ${CPU:-2}, builds alternating. Scenarios are
# bench/engine's, all six by default.
set -euo pipefail
A=$(realpath "${1:?dir A}")/target/release/enginebench
B=$(realpath "${2:?dir B}")/target/release/enginebench
ROUNDS=${3:-21}; shift 3 || shift $#
SC=${*:-notl longttl churn mixed resident gets}
tmp=$(mktemp -d)
echo "| scenario | A Ir/op | B Ir/op | | A evictions / expired | B evictions / expired |"
echo "|---|---|---|---|---|---|"
for s in $SC; do
  for v in A B; do
    bin=${!v}
    valgrind --tool=callgrind --callgrind-out-file="$tmp/$v.out" \
      --toggle-collect='enginebench::run_*' --zero-before=enginebench::measured \
      "$bin" "$s" >"$tmp/$v.txt" 2>/dev/null
  done
  awk -v s="$s" -v ta="$tmp/A.txt" -v tb="$tmp/B.txt" '
    function kv(f, k,   l, n, i, a) { getline l < f; close(f); n = split(l, a, "\t")
      for (i = 1; i <= n; i++) if (index(a[i], k "=") == 1) return substr(a[i], length(k) + 2) }
    FNR == 1 { f++ } /^summary:/ { ir[f] = $2 }
    END { oa = kv(ta, "ops"); ob = kv(tb, "ops")
      printf "| %s | %.1f | %.1f | %+.1f %% | %s / %s | %s / %s |\n", s, ir[1] / oa, ir[2] / ob,
        100 * (ir[2] / ob / (ir[1] / oa) - 1), kv(ta, "evictions"), kv(ta, "expired"),
        kv(tb, "evictions"), kv(tb, "expired") }' "$tmp/A.out" "$tmp/B.out"
done
echo
echo "| scenario | A ns/op, min / median | B ns/op, min / median |"
echo "|---|---|---|"
for s in $SC; do
  : >"$tmp/w"
  for _ in $(seq "$ROUNDS"); do
    for v in A B; do
      echo "$v $(taskset -c "${CPU:-2}" "${!v}" "$s" | sed -E 's/.*ns\/op=([0-9.]+).*/\1/')" >>"$tmp/w"
    done
  done
  sort -k2 -n "$tmp/w" | awk -v s="$s" '
    { x[$1, ++n[$1]] = $2 }
    END { printf "| %s | %.1f / %.1f | %.1f / %.1f |\n", s, x["A", 1], x["A", int((n["A"] + 1) / 2)],
      x["B", 1], x["B", int((n["B"] + 1) / 2)] }'
done
rm -rf "$tmp"
