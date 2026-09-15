"""Plot TwoPLPasha stable message rate and CXL-table hit rate on dual axes."""

import argparse
import csv
import os
from pathlib import Path

os.environ.setdefault("MPLCONFIGDIR", "/tmp/matplotlib")
import matplotlib.pyplot as plt

from scripts.plot.common import THROUGHPUT_FORMATTER


WORKLOAD_LABELS = {"tpcc": "TPCC", "ycsb_r50": "YCSB 50R/50W"}


def plot(input_path: Path, output_dir: Path) -> Path:
    with input_path.open(newline="") as handle:
        rows = [row for row in csv.DictReader(handle) if row.get("complete", "True").lower() == "true"]
    if not rows:
        raise ValueError(f"{input_path}: no complete results to plot")

    fig, axes = plt.subplots(1, 2, figsize=(10.2, 3.8), constrained_layout=True)
    legend_handles = []
    for ax, workload in zip(axes, WORKLOAD_LABELS):
        points = sorted(
            (int(row["hcr_capacity"]), float(row["received_messages_per_second"]),
             float(row["cxl_table_hit_rate"]))
            for row in rows if row["workload"] == workload
        )
        if not points:
            ax.set_visible(False)
            continue
        capacities = [point[0] for point in points]
        message_rate = [point[1] for point in points]
        hit_rate = [point[2] for point in points]
        message_line = ax.plot(capacities, message_rate, color="#0072b2", marker="o",
                               label="Messages/s")[0]
        hit_ax = ax.twinx()
        hit_line = hit_ax.plot(capacities, hit_rate, color="#d55e00", marker="s",
                               label="CXL table hit rate")[0]
        ax.set_xscale("log", base=2)
        ax.set_xticks(capacities, [str(value) for value in capacities], rotation=45, ha="right")
        ax.set_xlabel("HCR size (records)")
        ax.set_ylabel("Messages/s", color="#0072b2")
        hit_ax.set_ylabel("CXL table hit rate (%)", color="#d55e00")
        hit_ax.set_ylim(0, 100)
        ax.set_ylim(bottom=0)
        ax.yaxis.set_major_formatter(THROUGHPUT_FORMATTER)
        ax.tick_params(axis="y", colors="#0072b2")
        hit_ax.tick_params(axis="y", colors="#d55e00")
        ax.grid(axis="y", alpha=0.35)
        ax.set_title(WORKLOAD_LABELS[workload])
        if not legend_handles:
            legend_handles = [message_line, hit_line]

    fig.legend(legend_handles, [line.get_label() for line in legend_handles],
               loc="upper center", bbox_to_anchor=(0.5, 1.08), ncol=2, frameon=False)
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / "twopl_pasha_hcr_metrics.pdf"
    fig.savefig(output_path)
    plt.close(fig)
    return output_path


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path,
                        default=Path("results/parsed/twopl_pasha_hcr_metrics/twopl_pasha_hcr_metrics.csv"))
    parser.add_argument("--output-dir", type=Path, default=Path("results/figures/twopl_pasha_hcr_metrics"))
    args = parser.parse_args()
    print(f"wrote {plot(args.input, args.output_dir)}")


if __name__ == "__main__":
    main()
