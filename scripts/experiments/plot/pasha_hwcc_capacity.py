"""Plot Pasha HWcc-capacity experiment results."""

import argparse
import csv
import os
from collections import defaultdict
from pathlib import Path

os.environ.setdefault("MPLCONFIGDIR", "/tmp/matplotlib")
import matplotlib.pyplot as plt
from scripts.plot.common import THROUGHPUT_FORMATTER

STYLES = {
    "Pasha": ("#0072b2", "o", "Tigon"),
    "PashaLog": ("#d55e00", "s", "MEGALON"),
}
WORKLOADS = (("tpcc", "TPC-C"), ("ycsb_z07", "YCSB"))


def plot(input_path: Path, output_dir: Path):
    with input_path.open(newline="") as handle:
        rows = list(csv.DictReader(handle))
    groups = defaultdict(list)
    for row in rows:
        if row.get("complete", "True").lower() == "true":
            groups[row["workload"]].append(row)
    output_dir.mkdir(parents=True, exist_ok=True)
    capacities = sorted(
        {int(row["hwcc_capacity_mib"]) for workload, _ in WORKLOADS for row in groups[workload]},
        reverse=True,
    )
    x_positions = {capacity: index for index, capacity in enumerate(capacities)}
    tick_positions = range(0, len(capacities), 2)
    fig, axes = plt.subplots(1, 2, figsize=(3.5, 2.0), sharex=True, sharey=True, constrained_layout=True)
    for panel, (ax, (workload, workload_label)) in enumerate(zip(axes, WORKLOADS)):
        group = groups[workload]
        for protocol, (color, marker, label) in STYLES.items():
            points = sorted(
                ((int(row["hwcc_capacity_mib"]), float(row["throughput"])) for row in group
                 if row["protocol_label"] == protocol and row.get("throughput") not in (None, "")),
                reverse=True,
            )
            if points:
                ax.plot(
                    [x_positions[capacity] for capacity, _ in points],
                    [value for _, value in points],
                    marker=marker,
                    markersize=3,
                    linewidth=1,
                    color=color,
                    label=label,
                )
        ax.set_xticks(tick_positions, [str(capacities[position]) for position in tick_positions])
        ax.set_ylim(bottom=0)
        ax.grid(axis="y")
        ax.yaxis.set_major_formatter(THROUGHPUT_FORMATTER)
        ax.tick_params(axis="both", labelsize=7)
        ax.set_title(f"({chr(ord('a') + panel)}) {workload_label}", fontsize=8, pad=2)

    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(
        handles,
        labels,
        loc="outside upper center",
        ncol=len(STYLES),
        frameon=False,
        fontsize=7,
        handlelength=1.5,
        columnspacing=1,
    )
    fig.supxlabel("HCR capacity (MiB)", fontsize=8)
    fig.supylabel("Throughput (commits/s)", fontsize=8)
    fig.savefig(output_dir / "pasha_hwcc_capacity_throughput.pdf")
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=Path("results/parsed/pasha_hwcc_capacity/pasha_hwcc_capacity.csv"))
    parser.add_argument("--output-dir", type=Path, default=Path("results/figures/pasha_hwcc_capacity"))
    args = parser.parse_args(); plot(args.input, args.output_dir)


if __name__ == "__main__":
    main()
