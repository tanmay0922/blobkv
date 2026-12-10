"""Turn bench/results/steps.jsonl into the README chart and table.

    uv run --with matplotlib bench/charts.py

Writes docs/bench-light.svg, docs/bench-dark.svg and prints a Markdown table.
Each number is the median of the repeated runs.
"""

import json
import statistics
from collections import defaultdict
from pathlib import Path

import matplotlib

matplotlib.use("svg")
import matplotlib.pyplot as plt  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
RESULTS = ROOT / "bench" / "results" / "steps.jsonl"
DOCS = ROOT / "docs"

LABELS = {
    "1-memory": "1  memory only",
    "2-sqlite": "2  SQLite (1 file)",
    "3-sharding": "3  + 16 shards",
    "4-group-commit": "4  + group commit",
    "5-compression": "5  + zstd",
    "6-ttl": "6  + TTL",
    "7-current": "7  current",
}

# Validated palette (dataviz reference instance), light and dark steps.
THEMES = {
    "light": dict(surface="#ffffff", text="#191919", muted="#666666", grid="#e6e6e6",
                  series1="#257de0", series2="#f47230", reference="#b3b3b3"),
    "dark": dict(surface="#191919", text="#efefef", muted="#9c9c9c", grid="#333333",
                 series1="#338ced", series2="#e76624", reference="#5c5c5c"),
}


def load():
    runs = defaultdict(list)
    for line in RESULTS.read_text().splitlines():
        r = json.loads(line)
        runs[(r["step"], r["workload"])].append(r)
    return runs


def median(runs, step, workload, *path):
    vals = []
    for r in runs.get((step, workload), []):
        v = r
        for p in path:
            v = v.get(p) if isinstance(v, dict) else None
        if v is not None:
            vals.append(v)
    return statistics.median(vals) if vals else None


def summary(runs):
    rows = []
    for step in LABELS:
        rows.append(dict(
            step=step,
            set_ops=median(runs, step, "set-64k", "result", "set", "ops"),
            set_p50=median(runs, step, "set-64k", "result", "set", "p50"),
            set_p99=median(runs, step, "set-64k", "result", "set", "p99"),
            mixed_set=median(runs, step, "mixed-64k", "result", "set", "ops"),
            mixed_get=median(runs, step, "mixed-64k", "result", "get", "ops"),
            get_p99=median(runs, step, "mixed-64k", "result", "get", "p99"),
            disk_mb=(median(runs, step, "set-64k", "disk_kb") or 0) / 1024,
        ))
    return rows


def style_axis(ax, t):
    ax.set_facecolor(t["surface"])
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color(t["grid"])
    ax.tick_params(colors=t["muted"], labelsize=9, length=0)
    ax.xaxis.grid(True, color=t["grid"], linewidth=0.8)
    ax.set_axisbelow(True)


def chart(rows, theme, path):
    t = THEMES[theme]
    plt.rcParams.update({"font.family": "sans-serif", "font.size": 10, "svg.fonttype": "none"})
    fig, axes = plt.subplots(1, 3, figsize=(13, 4.4), sharey=True,
                             gridspec_kw=dict(width_ratios=[1.15, 1.15, 0.9], wspace=0.12))
    fig.patch.set_facecolor(t["surface"])
    ys = list(range(len(rows)))[::-1]  # step 1 at the top
    names = [LABELS[r["step"]] for r in rows]
    is_mem = [r["step"] == "1-memory" for r in rows]
    bar_h = 0.58

    # Panel 1: write throughput.
    ax = axes[0]
    style_axis(ax, t)
    vals = [r["set_ops"] or 0 for r in rows]
    colors = [t["reference"] if m else t["series1"] for m in is_mem]
    ax.barh(ys, vals, height=bar_h, color=colors, edgecolor=t["surface"], linewidth=2)
    top = max(vals) * 1.22
    for y, v in zip(ys, vals):
        ax.text(v + top * 0.015, y, f"{v:,.0f}", va="center", fontsize=9, color=t["text"])
    ax.set_xlim(0, top)
    ax.set_yticks(ys, names, color=t["text"], fontsize=10)
    ax.set_title("Writes per second", loc="left", color=t["text"], fontsize=11, fontweight="bold")
    ax.xaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f"{v/1000:.0f}k"))

    # Panel 2: write latency, p50 to p99 (dumbbell).
    ax = axes[1]
    style_axis(ax, t)
    hi = max(r["set_p99"] or 0 for r in rows) * 1.25
    for y, r in zip(ys, rows):
        p50, p99 = r["set_p50"], r["set_p99"]
        ax.plot([p50, p99], [y, y], color=t["grid"] if theme == "light" else t["muted"], linewidth=2, zorder=1)
        ax.scatter([p50], [y], s=64, color=t["series1"], zorder=2, edgecolors=t["surface"], linewidths=2)
        ax.scatter([p99], [y], s=64, color=t["series2"], zorder=2, edgecolors=t["surface"], linewidths=2)
        ax.text(p99 + hi * 0.02, y, f"{p99:.1f}", va="center", fontsize=9, color=t["text"])
    ax.set_xlim(0, hi)
    ax.set_title("Write latency (ms)", loc="left", color=t["text"], fontsize=11, fontweight="bold")
    # Legend as text keys (color + word), above the plot.
    ax.scatter([], [], s=64, color=t["series1"], label="p50 (typical)")
    ax.scatter([], [], s=64, color=t["series2"], label="p99 (slowest 1%)")
    # Top-right of the plot is empty (step 1's latencies are tiny), so the
    # legend sits there instead of crowding the title.
    leg = ax.legend(loc="upper right", ncol=1, frameon=False,
                    fontsize=9, handletextpad=0.3, borderaxespad=0.1)
    for txt in leg.get_texts():
        txt.set_color(t["text"])

    # Panel 3: disk used after writing the same data.
    ax = axes[2]
    style_axis(ax, t)
    disk = [r["disk_mb"] for r in rows]
    ax.barh(ys, disk, height=bar_h, color=t["series1"], edgecolor=t["surface"], linewidth=2)
    dtop = max(disk) * 1.3
    for y, v, m in zip(ys, disk, is_mem):
        label = "none (not saved)" if m else (f"{v/1024:.2f} GB" if v >= 1000 else f"{v:.0f} MB")
        ax.text(v + dtop * 0.02, y, label, va="center", fontsize=9, color=t["muted"] if m else t["text"])
    ax.set_xlim(0, dtop)
    ax.set_title("Disk used", loc="left", color=t["text"], fontsize=11, fontweight="bold")
    ax.xaxis.set_major_locator(matplotlib.ticker.MultipleLocator(512))
    ax.xaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f"{v/1024:g} GB" if v else "0"))

    fig.text(0.01, 0.985, "blobkv, step by step: 64 KB JSON writes", color=t["text"],
             fontsize=13, fontweight="bold", va="top")
    fig.text(0.01, 0.925, "64 clients, 30,000 SETs of realistic chart-layout JSON, median of 3 runs. "
             "Server and load generator on one Apple M5 MacBook Air. Step 1 keeps nothing on disk (reference only).",
             color=t["muted"], fontsize=9, va="top")
    fig.subplots_adjust(left=0.13, right=0.99, top=0.80, bottom=0.08)
    fig.savefig(path, facecolor=t["surface"])
    plt.close(fig)


def table(rows):
    print("| Step | SET/s | SET p50 | SET p99 | Mixed SET/s | Mixed GET/s | GET p99 | Disk |")
    print("|---|---|---|---|---|---|---|---|")
    for r in rows:
        disk = "—" if r["step"] == "1-memory" else (
            f"{r['disk_mb']/1024:.2f} GB" if r["disk_mb"] >= 1000 else f"{r['disk_mb']:.0f} MB")
        print(f"| {LABELS[r['step']].replace('  ', '. ', 1)} | {r['set_ops']:,.0f} | {r['set_p50']:.2f} ms | "
              f"{r['set_p99']:.1f} ms | {r['mixed_set']:,.0f} | {r['mixed_get']:,.0f} | {r['get_p99']:.1f} ms | {disk} |")


if __name__ == "__main__":
    rows = summary(load())
    DOCS.mkdir(exist_ok=True)
    for theme in THEMES:
        chart(rows, theme, DOCS / f"bench-{theme}.svg")
    table(rows)
