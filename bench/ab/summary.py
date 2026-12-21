#!/usr/bin/env python3
"""Summarise bench/ab/matrix.sh's cells (stdin or a file): per trace, the
mean miss ratio of A and B and their summed replay time; then how many
cells moved and by how much."""
import fileinput
import statistics

cells = {}
for line in fileinput.input():
    f = line.split()
    kv = dict(x.split("=", 1) for x in f if "=" in x)
    cells[(f[0], f[1], int(f[2]), int(f[3]))] = (float(kv["miss_ratio"]), float(kv["secs"]))

traces = sorted({k[1] for k in cells}, key=lambda w: [k[1] for k in cells].index(w))
print("| trace | A miss (mean) | B miss (mean) | A s | B s | |")
print("|---|---|---|---|---|---|")
diffs, ta, tb = [], 0.0, 0.0
for w in traces:
    keys = [k[1:] for k in cells if k[0] == "A" and k[1] == w and ("B",) + k[1:] in cells]
    a = [cells[("A",) + k] for k in keys]
    b = [cells[("B",) + k] for k in keys]
    sa, sb = sum(x[1] for x in a), sum(x[1] for x in b)
    ta, tb = ta + sa, tb + sb
    diffs += [y[0] - x[0] for x, y in zip(a, b)]
    print(f"| {w} | {statistics.mean(x[0] for x in a):.4f} | {statistics.mean(x[0] for x in b):.4f} "
          f"| {sa:.1f} | {sb:.1f} | {100 * (sb / sa - 1):+.1f} % |")
print(f"| all | | | {ta:.1f} | {tb:.1f} | {100 * (tb / ta - 1):+.1f} % |")
print(f"\n{len(diffs)} cells: B − A miss ratio mean {statistics.mean(diffs):+.5f}, "
      f"largest {max(diffs, key=abs):+.4f}; {sum(d < -0.0005 for d in diffs)} lower, "
      f"{sum(d > 0.0005 for d in diffs)} higher, the rest within 0.0005")
