#!/usr/bin/env python3
"""Markdown tables of what perf.sh or hitrate.sh wrote.

    bench/compare/summary.py perf <file>
    bench/compare/summary.py hitrate <file>
"""

import statistics
import sys
from collections import defaultdict

NAMES = {
    "oxicache": "oxicache",
    "memcached": "memcached",
    "valkey-lru": "Valkey LRU",
    "valkey-lfu": "Valkey LFU",
    "pogocache": "Pogocache",
    "pelikan-merge": "Pelikan",
    "pelikan-s3fifo": "Pelikan S3-FIFO",
    "lru": "exact LRU",
}


def fields(words):
    return {k: float(v) for k, _, v in (w.partition("=") for w in words) if v}


def table(title, columns, rows, best=None):
    """`rows`: (label, {column: value or (value, text)}); `best` picks the bold one."""
    columns = [c for c in NAMES if c in columns]
    print(f"\n{title}\n")
    print("| | " + " | ".join(NAMES[c] for c in columns) + " |")
    print("|---|" + "---|" * len(columns))
    for label, cells in rows:
        # The exact LRU is a yardstick, not a contestant.
        rivals = [cells[c][1] for c in columns if c in cells and c != "lru"]
        top = best(cells[c][0] for c in columns if c in cells and c != "lru") if best and rivals else None
        winners = {cells[c][1] for c in columns if c in cells and c != "lru" and cells[c][0] == top}
        print(
            f"| {label} | "
            + " | ".join(
                "failed" if c not in cells
                else f"**{cells[c][1]}**" if c != "lru" and cells[c][1] in winners
                else cells[c][1]
                for c in columns
            )
            + " |"
        )


def perf(lines):
    runs = defaultdict(lambda: defaultdict(list))
    shapes, servers = [], set()
    for line in lines:
        shape, server, *rest = line.split()
        if shape not in shapes:
            shapes.append(shape)
        servers.add(server)
        if f := fields(rest):
            runs[shape][server].append(f)

    def rows(key, text, spread=False, only=lambda shape: True):
        out = []
        for shape in filter(only, shapes):
            cells = {}
            for server, fs in runs[shape].items():
                v = [f[key] for f in fs]
                m = statistics.median(v)
                t = text(m)
                if spread:
                    t += f" ({text(min(v))}–{text(max(v))})"
                cells[server] = (m, t)
            out.append((shape, cells))
        return out

    def rps(v):
        return f"{v / 1e6:.2f}M" if v >= 1e6 else f"{v / 1e3:.0f}k"

    n = max(len(v) for s in runs.values() for v in s.values())
    print(f"Medians of {n} rounds, lowest and highest in parentheses.")
    table("Requests per second", servers, rows("rps", rps, True, lambda s: s != "paced"), max)
    table("Server CPU per request, µs", servers, rows("server_us", "{:.2f}".format, True), min)
    table("CPU of the whole machine per request, µs", servers, rows("machine_us", "{:.2f}".format), min)
    # In a pipeline at full load, latency is throughput read backwards.
    unpiped = lambda s: s == "paced" or s.endswith("-single")  # noqa: E731
    for name, key in [("median", "p50"), ("99th percentile", "p99"), ("99.9th percentile", "p999")]:
        table(f"Latency, {name}, µs", servers, rows(key, "{:.0f}".format, only=unpiped), min)
    table("GETs that hit", servers, rows("hits", "{:.1%}".format))
    table("Peak memory of the server, MiB", servers, rows("peak", "{:.0f}".format), min)
    refused = [(s, r, sum(f["refused"] for f in fs)) for s in shapes for r, fs in runs[s].items()]
    for shape, server, count in refused:
        if count:
            print(f"\n{NAMES[server]} refused {count:.0f} writes in {shape}.")


def hitrate(lines):
    cells = defaultdict(lambda: defaultdict(dict))
    servers = set()
    for line in lines:
        if line.startswith("#"):
            continue
        name, mb, server, *rest = line.split()
        servers.add(server)
        cells[(name, int(mb))][server] = fields(rest)
    names = list(dict.fromkeys(name for name, _ in cells))
    keys = sorted(cells, key=lambda k: (names.index(k[0]), k[1]))

    def rows(key, text):
        return [
            (f"{n}, {mb} MiB", {s: (f[key], text(f[key])) for s, f in cells[n, mb].items() if key in f})
            for n, mb in keys
        ]

    table("Hit ratio", servers, [
        (label, {s: (1 - v, f"{1 - v:.1%}") for s, (v, _) in c.items()})
        for label, c in rows("miss_ratio", str)
    ], max)
    if any("byte_miss_ratio" in f for c in cells.values() for f in c.values()):
        table("Byte hit ratio", servers, [
            (label, {s: (1 - v, f"{1 - v:.1%}") for s, (v, _) in c.items()})
            for label, c in rows("byte_miss_ratio", str)
        ], max)
    table("Peak memory of the server, MiB", servers - {"lru"}, rows("peak", "{:.0f}".format), min)


if __name__ == "__main__":
    if len(sys.argv) != 3 or sys.argv[1] not in ("perf", "hitrate"):
        sys.exit(__doc__)
    with open(sys.argv[2]) as f:
        {"perf": perf, "hitrate": hitrate}[sys.argv[1]](f.read().splitlines())
