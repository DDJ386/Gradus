"""Generate throughput and abort-rate figures for Gradus parameter sensitivity."""

import argparse
import csv
import os
from pathlib import Path

os.environ.setdefault("MPLCONFIGDIR", "/tmp/matplotlib")

from scripts.experiments.run.parameter_sensitivity import SWEEPS, WORKLOADS, Sweep
from scripts.plot.common import ABORT_FORMATTER, THROUGHPUT_FORMATTER

import matplotlib.pyplot as plt


WORKLOAD_LABELS = {
    "tpcc": "TPCC",
    "ycsb_r100": "YCSB 100R",
    "ycsb_r95": "YCSB 95R/5W",
    "ycsb_r50_w50": "YCSB 50R/50W",
    "ycsb_w100": "YCSB 100W",
}


def load(path: Path) -> list[dict]:
    with path.open(newline="") as handle:
        return list(csv.DictReader(handle))


def format_records(value: int) -> str:
    if value == 0:
        return "0"
    if value >= 1024**2 and value % 1024**2 == 0:
        return f"{value // 1024**2}M"
    if value >= 1024 and value % 1024 == 0:
        return f"{value // 1024}K"
    return str(value)


def format_bytes(value: int) -> str:
    if value == 0:
        return "0"
    if value == 1024**3:
        return "1 GiB"
    return f"{value // 1024**2} MiB"


def tick_labels(sweep_slug: str, values: tuple[int | float, ...]) -> list[str]:
    if sweep_slug == "hotset_size":
        return [format_records(int(value)) for value in values]
    if sweep_slug == "promotion_size":
        return [format_bytes(int(value)) for value in values]
    return [f"{float(value):g}" for value in values]


def is_complete(row: dict) -> bool:
    value = row.get("complete", True)
    return value if isinstance(value, bool) else value.lower() == "true"


def plot(rows: list[dict], output_dir: Path, workloads: set[str] | None = None) -> None:
    complete_rows = [row for row in rows if is_complete(row)]
    selected_workloads = workloads or set(WORKLOADS)
    output_dir.mkdir(parents=True, exist_ok=True)
    for workload in WORKLOADS:
        if workload not in selected_workloads:
            continue
        for sweep in SWEEPS:
            plot_sweep(complete_rows, output_dir, workload, sweep)


def plot_sweep(rows: list[dict], output_dir: Path, workload: str, sweep: Sweep) -> None:
    by_value = {
        float(row["parameter_value"]): row
        for row in rows
        if row.get("workload") == workload and row.get("sweep_slug") == sweep.slug
    }
    values = tuple(value for value in sweep.values if float(value) in by_value)
    if not values:
        return
    x_values = list(range(len(values)))
    for metric, ylabel, formatter in (
        ("throughput", "Throughput (commits/s)", THROUGHPUT_FORMATTER),
        ("abort_rate", "Abort rate", ABORT_FORMATTER),
    ):
        points = [by_value[float(value)] for value in values]
        if any(point.get(metric) in (None, "") for point in points):
            continue
        y_values = [float(point[metric]) for point in points]
        errors = [float(point.get(f"{metric}_repeat_stddev") or 0) for point in points]
        fig, ax = plt.subplots(figsize=(5.6, 3.8), constrained_layout=True)
        ax.errorbar(
            x_values,
            y_values,
            yerr=errors,
            color="#d55e00",
            marker="o",
            linewidth=1.8,
            capsize=3,
        )
        ax.set_xticks(x_values, tick_labels(sweep.slug, values))
        ax.set_xlabel(sweep.label)
        ax.set_ylabel(ylabel)
        ax.yaxis.set_major_formatter(formatter)
        ax.grid(axis="y")
        ax.set_axisbelow(True)
        ax.set_title(f"{WORKLOAD_LABELS[workload]}: {sweep.label}")
        fig.savefig(
            output_dir / f"{workload}_{sweep.slug}_{metric}.pdf",
            bbox_inches="tight",
        )
        plt.close(fig)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        type=Path,
        default=Path("results/parsed/parameter_sensitivity/parameter_sensitivity.csv"),
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("results/figures/parameter_sensitivity"),
    )
    parser.add_argument(
        "--workload",
        action="append",
        choices=WORKLOADS,
        help="plot only this workload; repeat the option to select multiple",
    )
    args = parser.parse_args()
    plot(
        load(args.input),
        args.output_dir,
        set(args.workload) if args.workload else None,
    )
    print(f"wrote figures to {args.output_dir}")


if __name__ == "__main__":
    main()
