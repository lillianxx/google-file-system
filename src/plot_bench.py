#!/usr/bin/env python3
"""Turn `go test -bench` output into tables, a CSV and graphs.

Usage:  python3 plot_bench.py [bench.txt] [--out bench_out]
        python3 plot_bench.py < bench.txt
"""
import argparse
import csv
import os
import re
import sys
from collections import defaultdict

LINE = re.compile(r'^(Benchmark\S*?)(?:-(\d+))?\s+(\d+)\s+(.+)$')
PAIR = re.compile(r'([-+]?\d*\.?\d+(?:[eE][-+]?\d+)?)\s+(\S+)')
META = re.compile(r'^(goos|goarch|pkg|cpu):\s*(.*)$')


def parse(text):
    meta, raw = {}, defaultdict(lambda: defaultdict(list))
    for line in text.splitlines():
        line = line.strip()
        m = META.match(line)
        if m:
            meta[m.group(1)] = m.group(2)
            continue
        m = LINE.match(line)
        if not m:
            continue
        name, rest = m.group(1), m.group(4)
        raw[name]["iterations"].append(float(m.group(3)))
        for val, unit in PAIR.findall(rest):
            raw[name][unit].append(float(val))
    # average repeated runs (-count=N)
    results = {n: {u: sum(v) / len(v) for u, v in d.items()} for n, d in raw.items()}
    return meta, results


def num(param):
    """'size=100B' -> 100, 'clients=4' -> 4, 'lease=1s' -> 1000 (ms)."""
    m = re.search(r'=([\d.]+)(ms|s|B)?', param)
    if not m:
        return 0
    v = float(m.group(1))
    return v * 1000 if m.group(2) == "s" else v


def group(results, base):
    rows = []
    for name, metrics in results.items():
        b, _, p = name.partition("/")
        if b == base:
            rows.append((p, metrics))
    rows.sort(key=lambda r: num(r[0]))
    return rows


def fmt(v):
    if v is None:
        return "-"
    if abs(v) >= 1000:
        return f"{v:,.0f}"
    return f"{v:.4g}"


def print_tables(results, out_dir):
    bases = []
    for name in results:
        b = name.partition("/")[0]
        if b not in bases:
            bases.append(b)
    all_units = []
    for b in bases:
        rows = group(results, b)
        units = [u for u in ("ns/op", "MB/s", "p50-us", "p99-us", "recovery-ms",
                             "data-bytes", "meta-bytes", "meta-bytes/chunk", "meta/data-%")
                 if any(u in m for _, m in rows)]
        for u in units:
            if u not in all_units:
                all_units.append(u)
        header = ["case"] + units
        table = [[p or "(single)"] + [fmt(m.get(u)) for u in units] for p, m in rows]
        widths = [max(len(str(x)) for x in col) for col in zip(header, *table)]
        print(f"\n{b}")
        print("  ".join(h.ljust(w) for h, w in zip(header, widths)))
        print("  ".join("-" * w for w in widths))
        for r in table:
            print("  ".join(str(c).ljust(w) for c, w in zip(r, widths)))

    path = os.path.join(out_dir, "results.csv")
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["benchmark"] + all_units)
        for name, m in results.items():
            w.writerow([name] + [m.get(u, "") for u in all_units])
    print(f"\nWrote {path}")


def make_graphs(meta, results, out_dir):
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("matplotlib not installed; skipping graphs (pip install matplotlib)")
        return

    title = f"{meta.get('goos', '?')}/{meta.get('goarch', '?')}  {meta.get('cpu', '')}".strip()

    def xy(base, unit, f=lambda v: v):
        pts = [(num(p), f(m[unit])) for p, m in group(results, base) if unit in m and m[unit]]
        return [x for x, _ in pts], [y for _, y in pts]

    def line(ax, base, unit, label=None, f=lambda v: v):
        xs, ys = xy(base, unit, f)
        if xs:
            ax.plot(xs, ys, marker="o", label=label)
        return bool(xs)

    # ---- reads
    if any(n.startswith("BenchmarkRead") for n in results):
        fig, axs = plt.subplots(1, 3, figsize=(15, 4))
        line(axs[0], "BenchmarkRead", "MB/s")
        axs[0].set(title="Read throughput (1 client)", xlabel="read size (bytes)", ylabel="MB/s", xscale="log")
        line(axs[1], "BenchmarkRead", "p50-us", "p50")
        line(axs[1], "BenchmarkRead", "p99-us", "p99")
        axs[1].set(title="Read latency (1 client)", xlabel="read size (bytes)", ylabel="microseconds", xscale="log")
        axs[1].legend()
        line(axs[2], "BenchmarkReadParallel", "MB/s")
        axs[2].set(title="Aggregate read throughput (10 KB reads)", xlabel="clients", ylabel="MB/s")
        fig.suptitle(title)
        fig.tight_layout()
        fig.savefig(os.path.join(out_dir, "read.png"), dpi=130)
        plt.close(fig)

    # ---- appends
    if any(n.startswith("BenchmarkAppend") for n in results):
        fig, axs = plt.subplots(1, 3, figsize=(15, 4))
        line(axs[0], "BenchmarkAppend", "p50-us", "p50")
        line(axs[0], "BenchmarkAppend", "p99-us", "p99")
        axs[0].set(title="Append latency (1 client)", xlabel="record size (bytes)", ylabel="microseconds", xscale="log")
        axs[0].legend()
        line(axs[1], "BenchmarkAppend", "MB/s")
        axs[1].set(title="Append throughput (1 client)", xlabel="record size (bytes)", ylabel="MB/s", xscale="log")
        ops = lambda ns: 1e9 / ns
        line(axs[2], "BenchmarkAppendSameFile", "ns/op", "same file", ops)
        line(axs[2], "BenchmarkAppendDifferentFiles", "ns/op", "different files", ops)
        axs[2].set(title="Append rate (100 B records)", xlabel="clients", ylabel="appends / second")
        axs[2].legend()
        fig.suptitle(title)
        fig.tight_layout()
        fig.savefig(os.path.join(out_dir, "append.png"), dpi=130)
        plt.close(fig)

    # ---- recovery
    rec = [(n, m["recovery-ms"]) for n, m in results.items() if "recovery-ms" in m]
    if rec:
        labels = [n.replace("BenchmarkRecovery", "") for n, _ in rec]
        vals = [v for _, v in rec]
        fig, ax = plt.subplots(figsize=(9, 0.5 * len(rec) + 1.5))
        ax.barh(labels, vals)
        ax.set(xscale="log", xlabel="recovery time (ms, log scale)", title="Recovery time\n" + title)
        for i, v in enumerate(vals):
            ax.text(v, i, " " + fmt(v), va="center")
        ax.invert_yaxis()
        fig.tight_layout()
        fig.savefig(os.path.join(out_dir, "recovery.png"), dpi=130)
        plt.close(fig)

    print(f"Wrote graphs to {out_dir}/ (read.png, append.png, recovery.png where data exists)")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("input", nargs="?", help="benchmark output file (default: stdin)")
    ap.add_argument("--out", default="bench_out", help="output directory")
    args = ap.parse_args()

    text = open(args.input).read() if args.input else sys.stdin.read()
    meta, results = parse(text)
    if not results:
        sys.exit("No benchmark lines found. Is this the output of `go test -bench`?")
    os.makedirs(args.out, exist_ok=True)
    print(f"{meta.get('goos', '?')}/{meta.get('goarch', '?')}  {meta.get('cpu', '')}")
    print_tables(results, args.out)
    make_graphs(meta, results, args.out)


if __name__ == "__main__":
    main()