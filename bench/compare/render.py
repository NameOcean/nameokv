#!/usr/bin/env python3
"""Turns run.sh CSVs into Markdown tables: one table per workload, one row per
case, one column per server, showing the median over runs and the spread.

    python3 bench/compare/render.py bench/compare/results/2026-12-08/*.csv
"""

import csv
import statistics
import sys
from collections import defaultdict


def fmt(xs, unit=""):
    if not xs:
        return ""
    m = statistics.median(xs)
    if len(xs) == 1 or max(xs) == min(xs):
        return f"{m:,.0f}{unit}" if m >= 100 else f"{m:g}{unit}"
    spread = (max(xs) - min(xs)) / m * 100 if m else 0
    return (f"{m:,.0f}" if m >= 100 else f"{m:.3g}") + f"{unit} ±{spread / 2:.0f}%"


def render(path):
    rows = list(csv.DictReader(open(path)))
    if not rows:
        return
    servers = list(dict.fromkeys(r["server"] for r in rows))
    cases = list(dict.fromkeys(r["case"] for r in rows))
    by = defaultdict(list)
    for r in rows:
        by[r["case"], r["server"]].append(r)

    print(f"### {rows[0]['workload']}\n")
    values = any(r["value"] for r in rows)
    if values:
        unit = next(r["unit"] for r in rows if r["unit"])
        print(f"Median over runs ({unit}).\n")
        print("| Case | " + " | ".join(servers) + " |")
        print("|---|" + "---:|" * len(servers))
        for c in cases:
            cells = []
            for s in servers:
                xs = [float(r["value"]) for r in by[c, s] if r["value"]]
                cells.append(fmt(xs) if xs else ("n/a" if by[c, s] else ""))
            print(f"| {c} | " + " | ".join(cells) + " |")
    else:
        print("ops/s (median ±half the range), then p99 ms. Server CPU is in % of one core.\n")
        print("| Case | " + " | ".join(f"{s} ops/s | p99" for s in servers) + " |")
        print("|---|" + "---:|---:|" * len(servers))
        for c in cases:
            cells = []
            for s in servers:
                rs = [r for r in by[c, s] if r["run"] != "0"]
                ops = [float(r["ops_sec"]) for r in rs if r["ops_sec"]]
                p99 = [float(r["p99_ms"]) for r in rs if r["p99_ms"]]
                cells += [fmt(ops) if ops else "n/a", f"{statistics.median(p99):.2f}" if p99 else ""]
            print(f"| {c} | " + " | ".join(cells) + " |")
        hot = [r for r in rows if r["client_cpu_pct"] and int(r["client_cpu_pct"]) > 80]
        if hot:
            print(f"\nClient CPU above 80% in {len(hot)} run(s): those numbers may be client-bound.")
    print()


for p in sys.argv[1:]:
    render(p)
