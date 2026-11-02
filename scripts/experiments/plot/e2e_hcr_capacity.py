"""Generate PDF figures for the parsed HCR-capacity experiment."""

import argparse
import csv
import os
from collections import defaultdict
from pathlib import Path

os.environ.setdefault("MPLCONFIGDIR", "/tmp/matplotlib")
from scripts.plot.common import THROUGHPUT_FORMATTER
import matplotlib.pyplot as plt
from matplotlib.ticker import MultipleLocator


CAPACITIES = (0, 1 * 1024 * 1024, 5 * 1024 * 1024, 10 * 1024 * 1024,
              20 * 1024 * 1024, 30 * 1024 * 1024)
PROTOCOLS = ("Sundial", "MEGALON", "Tigon", "Gradus")
WORKLOADS = (
    ("tpcc", "TPC-C"),
    ("ycsb_r50_w50", "YCSB-A ($\\theta=0.99$)"),
    ("ycsb_r95", "YCSB-B ($\\theta=0.99$)"),
    ("ycsb_r100", "YCSB-C ($\\theta=0.99$)"),
)
PROTOCOL_STYLES = {
    "Sundial": {"color": "#009e73", "marker": "^", "label": "Sundial"},
    "MEGALON": {"color": "#000000", "marker": "s", "label": "MEGALON"},
    "Tigon": {"color": "#0072b2", "marker": "D", "label": "Tigon"},
    "Gradus": {"color": "#d55e00", "marker": "o", "label": "Gradus"},
}


def load(path: Path) -> list[dict]:
    with path.open(newline="") as handle:
        return list(csv.DictReader(handle))


def plot(rows: list[dict], output_dir: Path) -> None:
    # Only complete configuration aggregates are plotted; incomplete rows stay
    # in the CSV for auditing but must not create misleading partial curves.
    rows = [row for row in rows if row.get("complete", "True").lower() == "true"]
    groups = defaultdict(list)
    for row in rows:
        if row.get("workload") in dict(WORKLOADS) and row.get("protocol_label") in PROTOCOLS:
            groups[row["workload"]].append(row)
    output_dir.mkdir(parents=True, exist_ok=True)

    metric = "throughput"
    displayed_capacities = tuple(reversed(CAPACITIES))
    x_positions = range(len(displayed_capacities))
    with plt.rc_context({
        "font.size": 8,
        "axes.labelsize": 8,
        "axes.titlesize": 8,
        "xtick.labelsize": 7,
        "ytick.labelsize": 7,
        "legend.fontsize": 7,
        "lines.linewidth": 1.1,
        "lines.markersize": 3.5,
    }):
      fig, axes = plt.subplots(2, 2, figsize=(3.5, 3.35), sharex=True, sharey="row")
      global_max = 0.0
      for panel, (ax, (workload, workload_label)) in enumerate(zip(axes.flat, WORKLOADS)):
          group = groups[workload]
          for protocol in PROTOCOLS:
              values_by_capacity = {
                int(row.get("hcr_size_bytes") or row["hcr_capacity"]): float(row[metric])
                for row in group
                if row["protocol_label"] == protocol
                and row.get("hcr_capacity") not in (None, "")
                and row.get(metric) not in (None, "")
            }
              points = [(position, values_by_capacity[capacity])
                      for position, capacity in enumerate(displayed_capacities)
                      if capacity in values_by_capacity]
              if not points:
                  continue
              global_max = max(global_max, max(y for _, y in points))
              style = PROTOCOL_STYLES[protocol]
              ax.plot([x for x, _ in points], [y for _, y in points], marker=style["marker"],
                      markersize=3.5, linewidth=1.1, color=style["color"], label=style["label"])
          ax.set_xticks(x_positions, [str(value // (1024 * 1024)) for value in displayed_capacities])
          ax.grid(axis="y", alpha=0.3, linewidth=0.6)
          ax.yaxis.set_major_formatter(THROUGHPUT_FORMATTER)
          ax.tick_params(axis="both", labelsize=7)
          # Keep panel captions close to the axes so the two rows do not
          # consume unnecessary vertical space.
          title_y = -0.10 if panel < 2 else -0.22
          ax.text(0.5, title_y, f"({chr(ord('a') + panel)}) {workload_label}",
                  transform=ax.transAxes, ha="center", va="top", fontsize=8)

      axes[0, 0].set_ylim(0, 800_000)
      axes[1, 0].set_ylim(0, global_max * 1.2 if global_max > 0 else 1)
      axes[1, 0].yaxis.set_major_locator(MultipleLocator(250_000))

      handles, labels = axes[0, 0].get_legend_handles_labels()
      fig.legend(handles, labels, loc="upper center", ncol=len(PROTOCOLS),
                 bbox_to_anchor=(0.595, 0.965), frameon=False, fontsize=7,
                 handlelength=1.5, columnspacing=0.8)
      fig.supxlabel("HCR capacity (MB)", y=0.012, fontsize=8)
      fig.supylabel("Throughput (commits/s)", x=0.03, fontsize=8)
      fig.subplots_adjust(left=0.20, right=0.99, bottom=0.16, top=0.89, hspace=0.24, wspace=0.20)
      fig.savefig(output_dir / "e2e_hcr_capacity_throughput.pdf")
      plt.close(fig)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=Path("results/parsed/e2e_hcr_capacity/e2e_hcr_capacity.csv"))
    parser.add_argument("--output-dir", type=Path, default=Path("results/figures/e2e_hcr_capacity"))
    args = parser.parse_args()
    plot(load(args.input), args.output_dir)
    print(f"wrote figures to {args.output_dir}")


if __name__ == "__main__":
    main()
