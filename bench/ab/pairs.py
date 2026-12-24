#!/usr/bin/env python3
"""The engine's wall time, two builds (bench/ab/build.sh) compared in slices:

    bench/ab/pairs.py <dir A> <dir B> [-p pairs] [-r restarts] [-m ms] scenario...

Both builds of a scenario (bench/engine's) are warmed up at once and then
measured in turn, a slice of a few milliseconds each, in the order A B B A.
A shared machine's speed drifts over seconds, so both slices of a pair see
about the same machine and their ratio is much steadier than either time.
The two are started again every <pairs> pairs: where their memory lands is
luck that a pair cannot cancel. Both run on CPU ${CPU:-2}.

One line per scenario: the median ns/op of A and B, the median of the pairs'
B/A - 1, its 95 % interval (bootstrap over restarts, then pairs), and the
median of each restart. An interval across 0 means no difference was shown.
A build against itself says what the machine can resolve. BENCH=framesbench
runs bench/frames instead (the server from input to answers).
"""
import argparse, os, random, statistics as st, subprocess

ap = argparse.ArgumentParser()
ap.add_argument("a")
ap.add_argument("b")
ap.add_argument("scenarios", nargs="+")
ap.add_argument("-p", "--pairs", type=int, default=100)
ap.add_argument("-r", "--restarts", type=int, default=6)
ap.add_argument("-m", "--ms", type=float, default=4)
o = ap.parse_args()
cpu = os.environ.get("CPU", "2")


class Build:
    def __init__(self, d, scenario):
        exe = os.path.join(d, "target/release", os.environ.get("BENCH", "enginebench"))
        self.p = subprocess.Popen(
            ["taskset", "-c", cpu, exe, scenario, "serve"],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)

    def ready(self):
        assert self.p.stdout.readline() == "ready\n"

    def slice(self, ops):
        self.p.stdin.write(f"{ops}\n")
        self.p.stdin.flush()
        return float(self.p.stdout.readline())

    def stop(self):
        self.p.stdin.close()
        self.p.wait()


def interval(runs, n=2000):
    rng, meds = random.Random(1), []
    for _ in range(n):
        picked = [rng.choice(runs) for _ in runs]
        meds.append(st.median(x for r in picked for x in rng.choices(r, k=len(r))))
    meds.sort()
    return meds[int(n * 0.025)], meds[int(n * 0.975)]


print("| scenario | A ns/op | B ns/op | B against A | 95 % | restarts |")
print("|---|---|---|---|---|---|", flush=True)
for s in o.scenarios:
    runs, at, bt = [], [], []
    for r in range(o.restarts):
        order = [Build(o.a, s), Build(o.b, s)] if r % 2 == 0 else [Build(o.b, s), Build(o.a, s)][::-1]
        for b in order:
            b.ready()
        a, b = order
        # Both, so that pair i is the same operations to both builds: what a
        # slice costs varies along a workload (a purge, a resize).
        ns, _ = a.slice(20000), b.slice(20000)
        ops = 16 * max(1, int(o.ms * 1e6 / ns / 16))
        ratios = []
        for i in range(o.pairs):
            if i % 2 == 0:
                x, y = a.slice(ops), b.slice(ops)
            else:
                y, x = b.slice(ops), a.slice(ops)
            ratios.append(y / x - 1)
            at.append(x)
            bt.append(y)
        a.stop(), b.stop()
        runs.append(ratios)
    lo, hi = interval(runs)
    print(f"| {s} | {st.median(at):.1f} | {st.median(bt):.1f} "
          f"| {100 * st.median(x for r in runs for x in r):+.1f} % | {100 * lo:+.1f} to {100 * hi:+.1f} "
          f"| {' '.join(f'{100 * st.median(r):+.1f}' for r in runs)} |", flush=True)
