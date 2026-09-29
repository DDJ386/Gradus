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
WORKLOADS = (("tpcc", "TPC-C"), ("ycsb_z099_r95", "YCSB, 95%R 5%W"))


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
    with plt.rc_context({"font.size": 8, "axes.labelsize": 8, "axes.titlesize": 8,
                         "xtick.labelsize": 7, "ytick.labelsize": 7, "legend.fontsize": 7,
                         "lines.linewidth": 1.1, "lines.markersize": 3.5}):
      fig, axes = plt.subplots(1, len(WORKLOADS), figsize=(3.5, 2.2), sharex=True, sharey=False)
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
                      markersize=3.5,
                      linewidth=1.1,
                      color=color,
                      label=label,
                  )
          ax.set_xticks(tick_positions, [str(capacities[position]) for position in tick_positions])
          ax.set_ylim(bottom=0)
          ax.grid(axis="y", alpha=0.3, linewidth=0.6)
          ax.yaxis.set_major_formatter(THROUGHPUT_FORMATTER)
          ax.tick_params(axis="both", labelsize=7)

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
      fig.supxlabel("HCR capacity (MiB)", y=0.005, fontsize=8)
      fig.supylabel("Throughput (commits/s)", x=0.015, fontsize=7)
      fig.subplots_adjust(left=0.16, right=0.99, bottom=0.33, top=0.82, wspace=0.3)
      for panel, (ax, (_, workload_label)) in enumerate(zip(axes, WORKLOADS)):
          position = ax.get_position()
          fig.text(
              position.x0 + position.width / 2,
              0.115,
              f"({chr(ord('a') + panel)}) {workload_label}",
              ha="center",
              va="bottom",
              fontsize=7,
          )
      fig.savefig(output_dir / "pasha_hwcc_capacity_throughput.pdf")
      plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=Path("results/parsed/pasha_hwcc_capacity/pasha_hwcc_capacity.csv"))
    parser.add_argument("--output-dir", type=Path, default=Path("results/figures/pasha_hwcc_capacity"))
    args = parser.parse_args(); plot(args.input, args.output_dir)


if __name__ == "__main__":
    main()
