#!/usr/bin/env python3
"""The server, two builds (bench/ab/build.sh) compared in slices:

    bench/ab/serve.py <dir A> <dir B> [-p pairs] [-r restarts] [-s secs] [workload...]

Both servers are up at once on the same CPUs (${SERVER_CPUS:-0}), prefilled,
and bench/compare/load (built first; ${LOAD}, from ${LOAD_CPUS:-1-3}) loads
them in turn for a fraction of a second each, in the order A B B A: what the
machine does over a minute falls on both, and an idle server costs nothing.
They start again every <pairs> pairs, for the luck of where memory lands.

One line per workload: the CPU time the server's threads ran per request
(schedstat: user and system time, without the load generator's), requests
per second, and p99 latency in microseconds, as medians, each with the
median of the pairs' B/A - 1 and its 95 % interval. An interval across 0
means no difference was shown. Then each build's peak RSS. All closed loop:
the server is saturated, unless its load generator is.
"""
import argparse, atexit, os, random, re, statistics as st, subprocess, time

# name: capacity, then bench/compare/load's options
WL = {
    "get-64x16": ("2G", "--keys 400000 --conns 64 --pipeline 16"),
    "get-256x1": ("2G", "--keys 400000 --conns 256"),
    "get-1x1": ("2G", "--keys 400000 --conns 1"),
    "get-16x1": ("2G", "--keys 400000 --conns 16"),
    "get4k-64x4": ("2G", "--keys 200000 --value 4096 --conns 64 --pipeline 4"),
    "get64k-16x1": ("2G", "--keys 10000 --value 65000 --conns 16"),
    "batch16-16x4": ("2G", "--keys 400000 --batch 16 --conns 16 --pipeline 4"),
    "mix10-64x16": ("2G", "--keys 400000 --writes 10 --conns 64 --pipeline 16"),
    "mix10-256x1": ("2G", "--keys 400000 --writes 10 --conns 256"),
    "set-64x16": ("2G", "--keys 400000 --writes 100 --conns 64 --pipeline 16"),
    "evict50-64x16": ("64M", "--keys 2000000 --writes 50 --conns 64 --pipeline 16"),
    "evict50-256x1": ("64M", "--keys 2000000 --writes 50 --conns 256"),
}
DEFAULT = ["get-64x16", "get-256x1", "get4k-64x4", "mix10-64x16", "evict50-64x16"]

ap = argparse.ArgumentParser()
ap.add_argument("a")
ap.add_argument("b")
ap.add_argument("workloads", nargs="*", default=DEFAULT)
ap.add_argument("-p", "--pairs", type=int, default=16)
ap.add_argument("-r", "--restarts", type=int, default=3)
ap.add_argument("-s", "--secs", type=float, default=0.2)
o = ap.parse_args()
server_cpus, load_cpus = os.environ.get("SERVER_CPUS", "0"), os.environ.get("LOAD_CPUS", "1-3")
LOAD = os.environ.get("LOAD", "bench/compare/load/target/release/load")
# One a CPU: a thread that has to share its CPU answers late by a whole slice
# of the scheduler, 4 ms, and that is then the p99.
load_threads = sum(int(c.split("-")[-1]) - int(c.split("-")[0]) + 1 for c in load_cpus.split(","))


class Server:
    def __init__(self, d, port, cap):
        self.addr = f"127.0.0.1:{port}"
        self.p = subprocess.Popen(
            ["taskset", "-c", server_cpus, os.path.join(d, "target/release/oxicache-server"),
             "--token", "t", "--zone", "a", "--tcp-addr", self.addr, "--capacity", cap],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        atexit.register(self.p.kill)

    def load(self, opts, *more):
        out = subprocess.run(
            ["taskset", "-c", load_cpus, LOAD, "oxi", self.addr, "--pid", str(self.p.pid),
             "--threads", str(load_threads), *opts.split(), *map(str, more)],
            check=True, capture_output=True, text=True).stdout
        return {k: float(v) for k, v in (f.split("=") for f in out.split())}

    def stop(self):
        hwm = int(re.search(r"VmHWM:\s+(\d+)", open(f"/proc/{self.p.pid}/status").read()).group(1))
        self.p.terminate()
        self.p.wait()
        return hwm / 1024


def summary(runs, n=2000):
    rng, meds = random.Random(1), []
    for _ in range(n):
        picked = [rng.choice(runs) for _ in runs]
        meds.append(st.median(x for r in picked for x in rng.choices(r, k=len(r))))
    meds.sort()
    m = st.median(x for r in runs for x in r)
    return f"{100 * m:+.1f} % ({100 * meds[int(n * .025)]:+.1f} to {100 * meds[int(n * .975)]:+.1f})"


KEYS = ["ran_ns", "rps", "p99"]
print("| workload | ns/req, A / B | B against A | req/s, A / B | B against A | p99, A / B | B against A | peak RSS, MiB |")
print("|---|---|---|---|---|---|---|---|", flush=True)
for name in o.workloads:
    cap, opts = WL[name]
    got, ratios, hwm, seed = ([], []), {k: [] for k in KEYS}, ([], []), 0
    for r in range(o.restarts):
        pair = [Server(o.a, 4501, cap), Server(o.b, 4502, cap)]
        time.sleep(0.4)
        for s in pair:
            s.load(opts, "--fill")
        for k in KEYS:
            ratios[k].append([])
        for i in range(-1, o.pairs):
            seed += 1
            x = [None, None]
            for v in (0, 1) if i % 2 == 0 else (1, 0):
                x[v] = pair[v].load(opts, "--seed", seed, "--warmup", 0.05 if i >= 0 else 1, "--secs", o.secs)
            if i < 0:
                continue
            for v in (0, 1):
                got[v].append(x[v])
            for k in KEYS:
                ratios[k][-1].append(x[1][k] / x[0][k] - 1)
        for v in (0, 1):
            hwm[v].append(pair[v].stop())
    cells = [f"{st.median(g[k] for g in got[0]):.0f} / {st.median(g[k] for g in got[1]):.0f} | {summary(ratios[k])}" for k in KEYS]
    print(f"| {name} | {' | '.join(cells)} | {max(hwm[0]):.0f} / {max(hwm[1]):.0f} |", flush=True)
