"""Plot Pasha HWcc-capacity experiment results."""

import argparse
import csv
import math
import os
from collections import defaultdict
from pathlib import Path

os.environ.setdefault("MPLCONFIGDIR", "/tmp/matplotlib")
import matplotlib.pyplot as plt
from matplotlib.ticker import MultipleLocator
from scripts.plot.common import THROUGHPUT_FORMATTER

STYLES = {
    "Pasha": ("#0072b2", "o", "Tigon"),
    "PashaLog": ("#d55e00", "s", "Tigon+"),
}


def plot(input_path: Path, output_dir: Path):
    with input_path.open(newline="") as handle:
        rows = list(csv.DictReader(handle))
    groups = defaultdict(list)
    for row in rows:
        if row.get("complete", "True").lower() == "true":
            groups[row["workload"]].append(row)
    output_dir.mkdir(parents=True, exist_ok=True)
    for workload, group in sorted(groups.items()):
        # Use categorical x positions so capacities are evenly spaced and read
        # from the largest capacity down to the smallest.
        capacities = sorted({int(row["hwcc_capacity_mib"]) for row in group}, reverse=True)
        x_positions = {capacity: index for index, capacity in enumerate(capacities)}
        for metric, ylabel, formatter in (("throughput", "Throughput (commits/s)", THROUGHPUT_FORMATTER),):
            fig, ax = plt.subplots(figsize=(5.6, 3.8), constrained_layout=True)
            for protocol, (color, marker, label) in STYLES.items():
                points = sorted(
                    ((int(r["hwcc_capacity_mib"]), float(r[metric])) for r in group
                     if r["protocol_label"] == protocol and r.get(metric) not in (None, "")),
                    reverse=True,
                )
                if points:
                    ax.plot(
                        [x_positions[x] for x, _ in points],
                        [y for _, y in points],
                        marker=marker,
                        color=color,
                        label=label,
                    )
            ax.set_xticks(range(len(capacities)), [str(x) for x in capacities])
            ax.set_xlabel("HWcc capacity (MiB)"); ax.set_ylabel(ylabel); ax.grid(axis="y")
            y_values = [float(row[metric]) for row in group if row.get(metric) not in (None, "")]
            tick_interval = 100_000
            upper_limit = max(tick_interval, math.ceil(max(y_values, default=0) / tick_interval) * tick_interval + tick_interval)
            ax.set_ylim(0, upper_limit)
            ax.yaxis.set_major_locator(MultipleLocator(tick_interval))
            ax.yaxis.set_major_formatter(formatter); ax.legend(); fig.savefig(output_dir / f"{workload}_{metric}.pdf"); plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=Path("results/parsed/pasha_hwcc_capacity/pasha_hwcc_capacity.csv"))
    parser.add_argument("--output-dir", type=Path, default=Path("results/figures/pasha_hwcc_capacity"))
    args = parser.parse_args(); plot(args.input, args.output_dir)


if __name__ == "__main__":
    main()
