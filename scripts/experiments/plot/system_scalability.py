"""Plot aggregate throughput for the system-scalability experiment."""

import argparse
import csv
import os
from pathlib import Path

os.environ.setdefault("MPLCONFIGDIR", "/tmp/matplotlib")

import matplotlib.pyplot as plt

from scripts.experiments.run.system_scalability import HOST_COUNTS, WORKLOADS
from scripts.plot.common import THROUGHPUT_FORMATTER


PROTOCOLS = ("Gradus", "Tigon", "Sundial")
STYLES = {
    "Gradus": {"color": "#d55e00", "marker": "o"},
    "Tigon": {"color": "#000000", "marker": "s"},
    "Sundial": {"color": "#009e73", "marker": "^"},
}
DISPLAY_LABELS = {"Tigon": "MEGALON"}
WORKLOAD_LABELS = {
    "tpcc": "TPC-C",
    "ycsb_r50_w50": "YCSB 50R/50W",
    "ycsb_r95": "YCSB 95R/5W",
}


def load(path: Path) -> list[dict]:
    with path.open(newline="") as handle:
        return list(csv.DictReader(handle))


def plot_workload(ax, rows: list[dict], workload: str) -> None:
    host_positions = {host_count: index for index, host_count in enumerate(HOST_COUNTS)}
    for protocol in PROTOCOLS:
        points = sorted(
            (int(row["host_count"]), float(row["throughput"]), float(row.get("throughput_repeat_stddev") or 0))
            for row in rows
            if row["workload"] == workload
            and row["protocol_label"] == protocol
            and row.get("throughput") not in (None, "")
        )
        if not points:
            continue
        style = STYLES[protocol]
        ax.errorbar(
            [host_positions[point[0]] for point in points],
            [point[1] for point in points],
            yerr=[point[2] for point in points],
            capsize=2,
            label=DISPLAY_LABELS.get(protocol, protocol),
            **style,
        )
    ax.set_xticks(range(len(HOST_COUNTS)), HOST_COUNTS)
    ax.set_xlabel("Host count")
    ax.set_ylabel("Aggregate throughput (commits/s)")
    ax.yaxis.set_major_formatter(THROUGHPUT_FORMATTER)
    ax.grid(axis="y", alpha=0.3)


def plot(rows: list[dict], output_dir: Path) -> None:
    rows = [row for row in rows if row.get("complete", "True").lower() == "true"]
    output_dir.mkdir(parents=True, exist_ok=True)
    available_workloads = [workload for workload in WORKLOADS if any(row["workload"] == workload for row in rows)]

    for workload in available_workloads:
        fig, ax = plt.subplots(figsize=(5.4, 3.8), constrained_layout=True)
        plot_workload(ax, rows, workload)
        ax.set_title(WORKLOAD_LABELS[workload])
        ax.legend(frameon=False)
        fig.savefig(output_dir / f"system_scalability_{workload}_throughput.pdf")
        plt.close(fig)

    if not available_workloads:
        return
    with plt.rc_context(
        {
            "font.size": 7,
            "axes.labelsize": 7,
            "xtick.labelsize": 6,
            "ytick.labelsize": 6,
            "legend.fontsize": 7,
            "lines.linewidth": 1.1,
            "lines.markersize": 3.5,
        }
    ):
        fig, axes = plt.subplots(1, len(available_workloads), figsize=(3.5, 2.2), squeeze=False)
        for index, (ax, workload) in enumerate(zip(axes[0], available_workloads)):
            plot_workload(ax, rows, workload)
            ax.set_title(f"({chr(ord('a') + index)}) {WORKLOAD_LABELS[workload]}")
            ax.set_ylabel("")
        handles, labels = axes[0][0].get_legend_handles_labels()
        fig.legend(handles, labels, loc="upper center", ncol=len(labels), frameon=False, bbox_to_anchor=(0.5, 0.995))
        fig.supylabel("Aggregate throughput (commits/s)", x=0.01, fontsize=7)
        fig.subplots_adjust(left=0.09, right=0.995, bottom=0.22, top=0.78, wspace=0.35)
        fig.savefig(output_dir / "system_scalability_combined_throughput.pdf")
        plt.close(fig)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        type=Path,
        default=Path("results/parsed/system_scalability/system_scalability.csv"),
    )
    parser.add_argument("--output-dir", type=Path, default=Path("results/figures/system_scalability"))
    args = parser.parse_args()
    plot(load(args.input), args.output_dir)
    print(f"wrote figures to {args.output_dir}")


if __name__ == "__main__":
    main()
