#!/usr/bin/env bash
# Build one revision for an A/B comparison (run from the repo root):
#
#   bench/ab/build.sh <rev> <dir>
#
# checks <rev> out in <dir>/src (a git worktree) and builds its server, CLI,
# hit-ratio harness and engine bench into <dir>/target/release. The two
# harnesses (bench/hitratio, bench/engine) are this checkout's, copied over
# <rev>'s, so two builds differ only in the code under test. <rev>'s core
# must have the `test-util` feature, which bench/engine takes. bench/frames
# needs the server's `bench` feature, and is built where <rev> has it.
# `git worktree remove --force <dir>/src` cleans up.
set -euo pipefail
rev=${1:?revision} out=$(realpath -m "${2:?output dir}")
root=$(git rev-parse --show-toplevel)
wt=$out/src
mkdir -p "$out"
[ -d "$wt" ] || git -C "$root" worktree add -q --detach "$wt" "$rev"
rm -rf "$wt/bench/hitratio/src" "$wt/bench/engine"
cp -r "$root/bench/hitratio/src" "$root/bench/hitratio/Cargo.toml" "$wt/bench/hitratio/"
mkdir -p "$wt/bench/engine"
cp -r "$root/bench/engine/src" "$root/bench/engine/Cargo.toml" "$wt/bench/engine/"
# The background thread's part between two ticks: revisions before round 58
# have none.
grep -q 'pub fn tidy' "$wt/crates/core/src/lib.rs" ||
  sed -i '/^ *c\.tidy();$/d' "$wt"/bench/{engine,hitratio}/src/*.rs
export CARGO_TARGET_DIR=$out/target
(cd "$wt" && cargo build --release -q -p oxicache-server -p oxicache-cli)
(cd "$wt/bench/hitratio" && cargo build --release -q)
(cd "$wt/bench/engine" && cargo build --release -q)
if grep -q '^bench = ' "$wt/crates/server/Cargo.toml"; then
  rm -rf "$wt/bench/frames" && cp -r "$root/bench/frames" "$wt/bench/"
  (cd "$wt/bench/frames" && cargo build --release -q)
fi
echo "$out/target/release: $(git -C "$wt" rev-parse --short HEAD)"
