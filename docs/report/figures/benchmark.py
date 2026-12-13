"""Benchmark figures and tables of the report, from the output of scripts/claims_benchmark.py.

    python -m scripts.claims_benchmark fetch          # results/gke/claims-benchmark/bp.json
    python docs/report/figures/benchmark.py [results/gke/claims-benchmark/bp.json]

Writes benchmark-stream.csv, benchmark-batch.csv (kept in Git, so the report builds without the results
folder) and fig-stream-latency.pdf, fig-batch-scaling.pdf. Without an argument it only redraws from the CSVs.
"""
from __future__ import annotations

import csv
import json
import statistics
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
STEPS = {"Bronze": ("bronze.claims_raw",), "Silver": ("silver.stays",), "Rejected rows": ("silver.stays_rejected",)}
COLORS = {"Bronze": "#9A5B1E", "Silver": "#4F6175", "Rejected rows": "#B3332E", "Gold": "#A07A00", "Other": "#BBBBBB"}


def spread(values):
    values = [float(v) for v in values if v is not None]
    return (statistics.mean(values), statistics.stdev(values) if len(values) > 1 else 0.0, len(values))


def export(path: Path) -> None:
    run = json.loads(path.read_text(encoding="utf-8"))
    rows = []
    for result in run["stream"]:
        if result.get("error"):
            continue
        for step in result["steps"]:
            if not step["warm_up"]:
                rows.append(dict(seed=result["seed"], rate=step["rate"], p50=step["latency"]["p50"],
                                 p95=step["latency"]["p95"], drained_seconds=step["drained_seconds"]))
    _write(HERE / "benchmark-stream.csv", rows)
    rows = []
    for result in run["batch"]:
        if result.get("error"):
            continue
        tables = {name: value["seconds"] if isinstance(value, dict) else value
                  for name, value in (result.get("tables") or {}).items()}
        row = dict(seed=result["seed"], copies=result["copies"], seconds=result["seconds"],
                   rows_per_second=result["rows_per_second"])
        for step, names in STEPS.items():
            row[step] = sum(tables.get(name, 0) for name in names)
        row["Gold"] = round(sum(value for name, value in tables.items() if name.startswith("gold.")), 1)
        row["Other"] = round(result["seconds"] - sum(row[name] for name in (*STEPS, "Gold")), 1)
        rows.append(row)
    _write(HERE / "benchmark-batch.csv", rows)


def _write(path: Path, rows: list[dict]) -> None:
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def _read(name: str) -> list[dict]:
    with (HERE / name).open(encoding="utf-8") as handle:
        return [{key: float(value) for key, value in row.items()} for row in csv.DictReader(handle)]


def draw() -> None:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    plt.rcParams.update({"font.size": 9, "axes.spines.top": False, "axes.spines.right": False,
                         "axes.edgecolor": "#888888", "axes.labelcolor": "#333333", "xtick.color": "#333333",
                         "ytick.color": "#333333"})
    stream = _read("benchmark-stream.csv")
    rates = sorted({row["rate"] for row in stream})
    fig, ax = plt.subplots(figsize=(6.2, 2.8))
    for key, color, label in (("p50", "#1F5F8B", "median (p50)"), ("p95", "#C0392B", "95th percentile (p95)")):
        stats = [spread(row[key] for row in stream if row["rate"] == rate) for rate in rates]
        ax.errorbar(rates, [s[0] for s in stats], yerr=[s[1] for s in stats], color=color, marker="o",
                    markersize=4, linewidth=1.6, capsize=3, label=label)
        ax.annotate(label, (rates[-1], stats[-1][0]), xytext=(6, 0), textcoords="offset points", color=color,
                    va="center", fontsize=8)
    ax.set_xlabel("events per second sent to Kafka")
    ax.set_ylabel("seconds from Kafka to ClickHouse")
    ax.set_xticks(rates)
    ax.set_ylim(0, None)
    ax.set_xlim(rates[0] - 20, rates[-1] + 130)
    ax.grid(axis="y", color="#E5E5E5", linewidth=0.6)
    fig.tight_layout()
    fig.savefig(HERE / "fig-stream-latency.pdf")
    plt.close(fig)

    batch = _read("benchmark-batch.csv")
    sizes = sorted({row["copies"] for row in batch})
    fig, ax = plt.subplots(figsize=(6.2, 2.9))
    bottom = [0.0] * len(sizes)
    for part, color in COLORS.items():
        values = [statistics.mean(row[part] for row in batch if row["copies"] == size) for size in sizes]
        ax.bar(range(len(sizes)), values, 0.55, bottom=bottom, color=color, label=part, edgecolor="white",
               linewidth=1.0)
        bottom = [b + v for b, v in zip(bottom, values)]
    for index, size in enumerate(sizes):
        total = spread(row["seconds"] for row in batch if row["copies"] == size)
        speed = statistics.mean(row["rows_per_second"] for row in batch if row["copies"] == size)
        label = f"{total[0]:,.0f} s" + (f" ± {total[1]:,.0f}" if total[2] > 1 else "") + f"\n{speed:,.0f} rows/s"
        ax.text(index, bottom[index] + 30, label, ha="center", va="bottom", fontsize=8, color="#333333")
    ax.set_xticks(range(len(sizes)), [f"{size:.0f}×  ({5.20035 * size:.1f} M rows)" for size in sizes])
    ax.set_ylabel("seconds")
    ax.set_ylim(0, max(bottom) * 1.25)
    ax.grid(axis="y", color="#E5E5E5", linewidth=0.6)
    ax.set_axisbelow(True)
    ax.legend(frameon=False, fontsize=8, loc="upper left", ncol=1)
    fig.tight_layout()
    fig.savefig(HERE / "fig-batch-scaling.pdf")
    plt.close(fig)


if __name__ == "__main__":
    if len(sys.argv) > 1:
        export(Path(sys.argv[1]))
    draw()
