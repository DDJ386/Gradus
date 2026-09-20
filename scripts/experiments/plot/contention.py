"""Plot throughput for the contention sweep."""

import argparse
import csv
import os
from pathlib import Path

os.environ.setdefault("MPLCONFIGDIR", "/tmp/matplotlib")

import matplotlib.pyplot as plt
import matplotlib.ticker as ticker

VARIANT_ORDER = ("ownership", "anycast", "hotset")
STYLES = {
    "ownership": ("#4c78a8", "^", "Ownership"),
    "anycast": ("#e45756", "s", "Ownership + Anycast"),
    "hotset": ("#f58518", "o", "Ownership + Anycast + Hotset"),
}
WORKLOAD_ORDER = ("tpcc", "ycsb_r50_w50", "ycsb_r95")
WORKLOAD_LABELS = {
    "tpcc": "TPC-C",
    "ycsb_r50_w50": "YCSB 50R/50W",
    "ycsb_r95": "YCSB 95R/5W",
}
PAIRED_WORKLOADS = ("tpcc", "ycsb_r95")
PAIRED_WORKLOAD_LABELS = {
    "tpcc": "TPC-C",
    "ycsb_r95": "YCSB",
}
PAIRED_FIGURE_WIDTH = 3.5
PAIRED_LEGEND_LABELS = {
    "ownership": "Ownership",
    "anycast": "+ Anycast",
    "hotset": "+ Hotset",
}


def load(path):
    with path.open(newline="") as handle:
        return list(csv.DictReader(handle))


def plot_paired_metrics(rows, output_dir):
    """Place TPC-C and YCSB R95 panels side by side at a paper single-column width."""
    paired_rows = [row for row in rows if row["workload"] in PAIRED_WORKLOADS]
    if any(not any(row["workload"] == workload for row in paired_rows) for workload in PAIRED_WORKLOADS):
        return

    figures = (
        ("message_wait", "Message wait (us)", "message_wait"),
        ("access_with_req_rate", "Request rate", "request_rate"),
        ("throughput", "Throughput (M txn/s)", "throughput"),
    )
    with plt.rc_context({
        "font.size": 8,
        "axes.labelsize": 8,
        "axes.titlesize": 8,
        "legend.fontsize": 7,
        "xtick.labelsize": 7,
        "ytick.labelsize": 7,
        "lines.linewidth": 1.2,
        "lines.markersize": 4,
    }):
        for metric, ylabel, suffix in figures:
            fig, axes = plt.subplots(
                1,
                2,
                figsize=(PAIRED_FIGURE_WIDTH, 2.25),
                constrained_layout=True,
            )
            handles = []
            for ax, workload in zip(axes, PAIRED_WORKLOADS):
                workload_rows = [row for row in paired_rows if row["workload"] == workload]
                for slug in VARIANT_ORDER:
                    values = sorted(
                        (row for row in workload_rows
                         if row["variant_slug"] == slug and row.get(metric) not in (None, "")),
                        key=lambda row: int(row["contention_ratio"]),
                    )
                    if not values:
                        continue
                    color, marker, _label = STYLES[slug]
                    x = [int(row["contention_ratio"]) for row in values]
                    scale = 1e6 if metric == "throughput" else 1
                    y = [float(row[metric]) / scale for row in values]
                    errors = [float(row.get(f"{metric}_repeat_stddev") or 0) / scale for row in values]
                    line = ax.errorbar(
                        x,
                        y,
                        yerr=errors,
                        marker=marker,
                        color=color,
                        capsize=2,
                        label=PAIRED_LEGEND_LABELS[slug],
                    )
                    if workload == PAIRED_WORKLOADS[0]:
                        handles.append(line)
                ax.set_title(PAIRED_WORKLOAD_LABELS[workload], pad=2)
                ax.grid(axis="y", alpha=0.3, linewidth=0.6)
                ax.set_xlim(-3, 103)
                ax.set_xticks((0, 50, 100))
                if metric == "access_with_req_rate":
                    ax.set_ylim(bottom=0)
                    ax.yaxis.set_major_formatter(ticker.PercentFormatter(xmax=1, decimals=0))
                elif metric == "message_wait":
                    ax.set_ylim(bottom=0)
                elif metric == "throughput":
                    ax.set_ylim(bottom=0)

            fig.supylabel(ylabel)
            fig.supxlabel("Contention ratio (%)")
            fig.legend(
                handles=handles,
                labels=[PAIRED_LEGEND_LABELS[slug] for slug in VARIANT_ORDER],
                loc="outside upper center",
                ncol=3,
                frameon=False,
                columnspacing=0.8,
                handlelength=1.6,
                handletextpad=0.4,
            )
            fig.savefig(output_dir / f"contention_tpcc_ycsb_r95_{suffix}.pdf")
            plt.close(fig)


def plot(rows, output_dir):
    rows = [row for row in rows if row.get("complete", "True").lower() == "true"]
    output_dir.mkdir(parents=True, exist_ok=True)
    if not rows:
        return
    figures = (
        ("throughput", "Throughput (commits/s)", "throughput"),
        ("message_wait", "Average message wait (us)", "message_wait"),
        ("hotset_occupancy", "Hotset occupancy", "hotset_occupancy"),
        ("access_with_req_rate", "Accesses requiring ownership request", "request_rate"),
    )
    workloads = [workload for workload in WORKLOAD_ORDER if any(row["workload"] == workload for row in rows)]
    for workload in workloads:
        workload_rows = [row for row in rows if row["workload"] == workload]
        for metric, ylabel, suffix in figures:
            fig, ax = plt.subplots(figsize=(6.2, 4.0), constrained_layout=True)
            plotted = False
            for slug in VARIANT_ORDER:
                values = sorted(
                    (row for row in workload_rows
                     if row["variant_slug"] == slug and row.get(metric) not in (None, "")),
                    key=lambda row: int(row["contention_ratio"]),
                )
                if not values:
                    continue
                plotted = True
                color, marker, label = STYLES[slug]
                x = [int(row["contention_ratio"]) for row in values]
                y = [float(row[metric]) for row in values]
                errors = [float(row.get(f"{metric}_repeat_stddev") or 0) for row in values]
                ax.errorbar(x, y, yerr=errors, marker=marker, color=color, capsize=3, label=label)
            if not plotted:
                plt.close(fig)
                continue
            ax.set_xlabel("Cross-partition / remote transaction ratio (%)")
            ax.set_ylabel(ylabel)
            ax.set_title(WORKLOAD_LABELS[workload])
            if metric == "hotset_occupancy":
                ax.set_ylim(0, 1)
            if metric == "access_with_req_rate":
                ax.set_ylim(bottom=0)
            ax.grid(True, alpha=0.3)
            ax.legend()
            fig.savefig(output_dir / f"contention_{workload}_{suffix}.pdf", bbox_inches="tight")
            plt.close(fig)

    plot_paired_metrics(rows, output_dir)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=Path("results/parsed/contention/contention.csv"))
    parser.add_argument("--output-dir", type=Path, default=Path("results/figures/contention"))
    args = parser.parse_args()
    plot(load(args.input), args.output_dir)
    print(f"wrote figures to {args.output_dir}")


if __name__ == "__main__":
    main()
