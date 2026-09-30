"""Generate the grouped throughput and message-wait chart for the Gradus ablation."""

import argparse
import csv
import os
from pathlib import Path

os.environ.setdefault("MPLCONFIGDIR", "/tmp/matplotlib")

import matplotlib.pyplot as plt
from matplotlib.lines import Line2D

from scripts.experiments.run.ablation import VARIANTS
from scripts.plot.common import THROUGHPUT_FORMATTER


VARIANT_STYLES = {
    "ownership": {"color": "#4c78a8", "hatch": ""},
    "hotset": {"color": "#f58518", "hatch": "//"},
    "promotion": {"color": "#54a24b", "hatch": ".."},
    "anycast": {"color": "#e45756", "hatch": "xx"},
    "sundial": {"color": "#79706e", "hatch": "\\\\"},
}
WORKLOAD_LINE_STYLES = {
    "tpcc": "-",
    "ycsb_r50": "-",
    "ycsb_r95": "-",
}
MESSAGE_WAIT_COLOR = "#333333"
WORKLOAD_ORDER = (
    "tpcc",
    "ycsb_r50",
    "ycsb_r95",
)
WORKLOAD_LABELS = {
    "tpcc": "TPCC",
    "ycsb_r50": "YCSB 50R/50W",
    "ycsb_r95": "YCSB 95R/5W",
}
SINGLE_COLUMN_WIDTH = 3.5
FIGURE_HEIGHT = 2.2


def load(path: Path) -> list[dict]:
    with path.open(newline="") as handle:
        return list(csv.DictReader(handle))


def plot(rows: list[dict], output_dir: Path) -> None:
    rows = [row for row in rows if row.get("complete", "True").lower() == "true"]
    variant_order = [variant.slug for variant in VARIANTS if variant.slug == "sundial"] + [
        variant.slug for variant in VARIANTS if variant.slug != "sundial"
    ]
    variant_labels = {variant.slug: variant.label for variant in VARIANTS}
    complete_keys = {(row["workload"], row["variant_slug"]) for row in rows}
    workloads = [
        workload
        for workload in WORKLOAD_ORDER
        if all((workload, variant_slug) in complete_keys for variant_slug in variant_order)
    ]
    output_dir.mkdir(parents=True, exist_ok=True)
    if not workloads:
        return

    by_key = {(row["workload"], row["variant_slug"]): row for row in rows}
    width = 0.16
    group_centers = list(range(len(workloads)))
    with plt.rc_context(
        {
            "font.size": 8,
            "axes.labelsize": 8,
            "axes.titlesize": 8,
            "legend.fontsize": 7,
            "xtick.labelsize": 7,
            "ytick.labelsize": 7,
        }
    ):
        fig, ax = plt.subplots(figsize=(SINGLE_COLUMN_WIDTH, FIGURE_HEIGHT), constrained_layout=True)
        message_wait_ax = ax.twinx()
        for variant_index, variant_slug in enumerate(variant_order):
            x_values = [
                center + (variant_index - (len(variant_order) - 1) / 2) * width
                for center in group_centers
            ]
            values = []
            errors = []
            for workload in workloads:
                row = by_key.get((workload, variant_slug))
                values.append(float(row["throughput"]) if row is not None else 0.0)
                errors.append(float(row.get("throughput_repeat_stddev") or 0) if row is not None else 0.0)
            style = VARIANT_STYLES[variant_slug]
            ax.bar(
                x_values,
                values,
                width=width,
                yerr=errors,
                capsize=2,
                label=variant_labels[variant_slug],
                color=style["color"],
                hatch=style["hatch"],
                edgecolor="black",
                linewidth=0.7,
            )
        for workload_index, workload in enumerate(workloads):
            message_wait_values = []
            message_wait_x = []
            for variant_index, variant_slug in enumerate(variant_order):
                row = by_key.get((workload, variant_slug))
                value = row.get("message_wait") if row is not None else None
                message_wait_values.append(float(value) if value not in (None, "") else float("nan"))
                message_wait_x.append(
                    group_centers[workload_index]
                    + (variant_index - (len(variant_order) - 1) / 2) * width
                )
            message_wait_ax.plot(
                message_wait_x,
                message_wait_values,
                color=MESSAGE_WAIT_COLOR,
                linestyle=WORKLOAD_LINE_STYLES[workload],
                marker="^",
                markersize=4.0,
                linewidth=1.0,
                label="_nolegend_",
            )

        ax.set_xticks(group_centers, [WORKLOAD_LABELS[workload] for workload in workloads])
        ax.set_ylabel("Throughput (commits/s)")
        ax.yaxis.set_major_formatter(THROUGHPUT_FORMATTER)
        ax.grid(axis="y", alpha=0.3, linewidth=0.6)
        ax.set_axisbelow(True)
        message_wait_ax.set_ylabel("Average message wait (us)")
        message_wait_ax.grid(False)
        bar_handles, bar_labels = ax.get_legend_handles_labels()
        message_wait_handle = Line2D(
            [0],
            [0],
            color=MESSAGE_WAIT_COLOR,
            linestyle="-",
            marker="^",
            markersize=4.0,
            linewidth=1.0,
            label="Avg msg wait",
        )
        fig.legend(
            bar_handles + [message_wait_handle],
            bar_labels + [message_wait_handle.get_label()],
            ncols=4,
            loc="outside upper center",
            frameon=False,
            fontsize=7,
            columnspacing=0.4,
            handlelength=0.8,
            handletextpad=0.25,
        )
        fig.savefig(output_dir / "ablation_throughput.pdf")
        plt.close(fig)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        type=Path,
        default=Path("results/parsed/ablation/ablation.csv"),
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("results/figures/ablation"),
    )
    args = parser.parse_args()
    plot(load(args.input), args.output_dir)
    print(f"wrote figures to {args.output_dir}")


if __name__ == "__main__":
    main()
