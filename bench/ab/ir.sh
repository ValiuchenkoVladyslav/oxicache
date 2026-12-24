#!/usr/bin/env bash
# Instructions per operation of bench/engine's scenarios, two builds
# (bench/ab/build.sh) compared:
#
#   bench/ab/ir.sh <dir A> <dir B> scenario...
#
# callgrind counts the measured loop only; a run is deterministic up to the
# hash seed. BENCH=framesbench runs bench/frames (the server's side of it)
# instead. ${LANES:-3} runs at once. valgrind has no AVX-512: a path taken only
# on a CPU with it is not counted, and a build that requires it dies.
set -euo pipefail
export BENCH=${BENCH:-enginebench}
A=$(realpath "${1:?dir A}")/target/release/$BENCH
B=$(realpath "${2:?dir B}")/target/release/$BENCH
shift 2
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
run() {
  valgrind --tool=callgrind --callgrind-out-file="$tmp/$2.$3" \
    --toggle-collect="$BENCH::run_*" --zero-before="$BENCH::measured" \
    "$1" "$3" 2>/dev/null >"$tmp/$2.$3.txt"
  awk -v ops="$(sed -E 's/.*ops=([0-9]+).*/\1/' "$tmp/$2.$3.txt")" \
    '/^summary:/ { printf "%.1f\n", $2 / ops }' "$tmp/$2.$3" >"$tmp/$2.$3.ir"
}
export -f run
export tmp
for s in "$@"; do echo "$A A $s"; echo "$B B $s"; done |
  xargs -P "${LANES:-3}" -L1 bash -c 'run "$@"' _
echo "| scenario | A Ir/op | B Ir/op | B against A |"
echo "|---|---|---|---|"
for s in "$@"; do
  awk -v s="$s" -v a="$(cat "$tmp/A.$s.ir")" -v b="$(cat "$tmp/B.$s.ir")" \
    'BEGIN { printf "| %s | %.1f | %.1f | %+.1f %% |\n", s, a, b, 100 * (b / a - 1) }'
done
