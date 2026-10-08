"""Plot throughput for the workload-characteristics sensitivity experiment."""

import argparse
import csv
import os
from pathlib import Path

os.environ.setdefault("MPLCONFIGDIR", "/tmp/matplotlib")

import matplotlib.pyplot as plt

from scripts.plot.common import THROUGHPUT_FORMATTER


PROTOCOLS = ("Gradus", "MEGALON", "Tigon", "Sundial")
STYLES = {
    "Gradus": {"color": "#d55e00", "marker": "o"},
    "MEGALON": {"color": "#000000", "marker": "s"},
    "Tigon": {"color": "#0072b2", "marker": "D"},
    "Sundial": {"color": "#009e73", "marker": "^"},
}
DISPLAY_LABELS = {}

FIGURES = (
    ("ycsb", "Zipf theta", lambda row: float(row["zipf_theta"]), lambda value: f"{value:g}"),
    (
        "tpcc",
        "Cross-warehouse probability (NewOrder/Payment, %)",
        lambda row: (int(row["neworder_remote_ratio"]), int(row["payment_remote_ratio"])),
        lambda value: f"{value[0]}/{value[1]}",
    ),
)


def load(path: Path) -> list[dict]:
    with path.open(newline="") as handle:
        return list(csv.DictReader(handle))


def plot_benchmark(ax, rows: list[dict], benchmark: str, xlabel: str, x_value, x_label) -> None:
    benchmark_rows = [row for row in rows if row["benchmark"] == benchmark]
    all_x = sorted({x_value(row) for row in benchmark_rows})
    positions = {value: index for index, value in enumerate(all_x)}
    for protocol in PROTOCOLS:
        values = sorted(
            (row for row in benchmark_rows if row["protocol_label"] == protocol),
            key=x_value,
        )
        if not values:
            continue
        style = STYLES[protocol]
        x = [positions[x_value(row)] for row in values]
        y = [float(row["throughput"]) for row in values]
        errors = [float(row.get("throughput_repeat_stddev") or 0) for row in values]
        ax.errorbar(x, y, yerr=errors, capsize=2, label=DISPLAY_LABELS.get(protocol, protocol), **style)
    ax.set_xticks(range(len(all_x)), [x_label(value) for value in all_x])
    ax.set_xlabel(xlabel)
    ax.set_ylabel("Throughput (commits/s)")
    ax.yaxis.set_major_formatter(THROUGHPUT_FORMATTER)
    ax.grid(axis="y", alpha=0.3, linewidth=0.6)


def plot(rows: list[dict], output_dir: Path) -> None:
    rows = [row for row in rows if str(row.get("complete", True)).lower() == "true"]
    output_dir.mkdir(parents=True, exist_ok=True)
    if all(any(row["benchmark"] == benchmark for row in rows) for benchmark, *_ in FIGURES):
        with plt.rc_context(
            {
                "font.size": 8,
                "axes.labelsize": 8,
                "axes.titlesize": 8,
                "xtick.labelsize": 7,
                "ytick.labelsize": 7,
                "legend.fontsize": 7,
                "lines.linewidth": 1.1,
                "lines.markersize": 3.5,
            }
        ):
            fig, axes = plt.subplots(1, 2, figsize=(3.5, 2.2))
            combined_figures = tuple(reversed(FIGURES))
            titles = (
                "TPC-C: varying\ncross-warehouse percentage",
                "YCSB-A: varying\nskewness (Zipfian $\\theta$)",
            )
            for index, (ax, (benchmark, xlabel, x_value, x_label), title) in enumerate(
                zip(axes, combined_figures, titles)
            ):
                plot_benchmark(ax, rows, benchmark, "", x_value, x_label)
                ax.set_ylabel("")
                ax.set_ylim(bottom=0)
                ax.tick_params(axis="both", pad=1.5)
                if benchmark == "tpcc":
                    plt.setp(ax.get_xticklabels(), rotation=75, ha="right", rotation_mode="anchor")
            handles, labels = axes[1].get_legend_handles_labels()
            fig.legend(
                handles,
                labels,
                loc="upper center",
                ncol=len(labels),
                frameon=False,
                bbox_to_anchor=(0.5, 0.98),
                columnspacing=0.8,
            )
            fig.supylabel("Throughput (commits/s)", x=0.03, fontsize=8)
            fig.subplots_adjust(left=0.16, right=0.99, bottom=0.32, top=0.84, wspace=0.34)
            position = axes[1].get_position()
            axes[1].set_position([position.x0 - 0.01, position.y0, position.width, position.height])
            for index, (ax, title) in enumerate(zip(axes, titles)):
                position = ax.get_position()
                fig.text(
                    position.x0 + position.width / 2,
                    0.045,
                    f"({chr(ord('a') + index)}) {title}",
                    ha="center",
                    va="bottom",
                    fontsize=8,
                    linespacing=1.2,
                    multialignment="center",
                )
            fig.savefig(output_dir / "workload_sensitivity_combined_throughput.pdf")
            plt.close(fig)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        type=Path,
        default=Path("results/parsed/workload_sensitivity/workload_sensitivity.csv"),
    )
    parser.add_argument("--output-dir", type=Path, default=Path("results/figures/workload_sensitivity"))
    args = parser.parse_args()
    plot(load(args.input), args.output_dir)
    print(f"wrote figures to {args.output_dir}")


if __name__ == "__main__":
    main()
