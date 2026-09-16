"""Plot fixed-HCR TwoPLPasha metrics across YCSB key counts."""

import argparse
import csv
import os
from pathlib import Path

os.environ.setdefault("MPLCONFIGDIR", "/tmp/matplotlib")
import matplotlib.pyplot as plt

from scripts.plot.common import THROUGHPUT_FORMATTER


def plot(input_path: Path, output_dir: Path) -> Path:
    with input_path.open(newline="") as handle:
        rows = [row for row in csv.DictReader(handle) if row.get("complete", "True").lower() == "true"]
    if not rows:
        raise ValueError(f"{input_path}: no complete results to plot")

    ycsb_points = sorted(
        (int(row["key_count"]), float(row["received_messages_per_second"]),
         float(row["cxl_table_hit_rate"]))
        for row in rows if row["workload"] == "ycsb_r50" and row.get("key_count")
    )
    tpcc_points = [
        (float(row["received_messages_per_second"]), float(row["cxl_table_hit_rate"]))
        for row in rows if row["workload"] == "tpcc"
    ]

    fig, axes = plt.subplots(1, 2 if tpcc_points else 1, figsize=(9.6 if tpcc_points else 5.8, 3.8),
                             squeeze=False, constrained_layout=True)

    def draw(ax, points, x_values, x_labels, xlabel, title):
        message_rate = [point[-2] if len(point) == 3 else point[0] for point in points]
        hit_rate = [point[-1] for point in points]
        message_line = ax.plot(x_values, message_rate, color="#0072b2", marker="o",
                               label="Messages/s")[0]
        hit_ax = ax.twinx()
        hit_line = hit_ax.plot(x_values, hit_rate, color="#d55e00", marker="s",
                               label="CXL table hit rate")[0]
        ax.set_xticks(x_values, x_labels)
        ax.set_xlabel(xlabel)
        ax.set_ylabel("Messages/s", color="#0072b2")
        hit_ax.set_ylabel("CXL table hit rate (%)", color="#d55e00")
        hit_ax.set_ylim(0, 100)
        ax.set_ylim(bottom=0)
        ax.yaxis.set_major_formatter(THROUGHPUT_FORMATTER)
        ax.tick_params(axis="y", colors="#0072b2")
        hit_ax.tick_params(axis="y", colors="#d55e00")
        ax.grid(axis="y", alpha=0.35)
        ax.set_title(title)
        ax.legend([message_line, hit_line], [message_line.get_label(), hit_line.get_label()],
                  loc="best", frameon=False)

    draw(axes[0, 0], ycsb_points, [point[0] for point in ycsb_points],
         [f"{point[0] // 1000}K" for point in ycsb_points], "YCSB key count",
         "YCSB 50R/50W")
    if tpcc_points:
        draw(axes[0, 1], tpcc_points, [0], ["100 MiB"], "HCR size", "TPCC")
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / "twopl_pasha_key_count_metrics.pdf"
    fig.savefig(output_path)
    plt.close(fig)
    return output_path


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path,
                        default=Path("results/parsed/twopl_pasha_key_count_metrics/twopl_pasha_key_count_metrics.csv"))
    parser.add_argument("--output-dir", type=Path, default=Path("results/figures/twopl_pasha_key_count_metrics"))
    args = parser.parse_args()
    print(f"wrote {plot(args.input, args.output_dir)}")


if __name__ == "__main__":
    main()
