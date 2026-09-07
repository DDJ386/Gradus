"""Plot Pasha HWcc-capacity experiment results."""

import argparse
import csv
import os
from collections import defaultdict
from pathlib import Path

os.environ.setdefault("MPLCONFIGDIR", "/tmp/matplotlib")
import matplotlib.pyplot as plt
from scripts.plot.common import ABORT_FORMATTER, THROUGHPUT_FORMATTER

CAPACITIES = (5, 10, 20, 40, 80, 120, 160, 200)
STYLES = {"Pasha": ("#0072b2", "o"), "PashaLog": ("#d55e00", "s")}


def plot(input_path: Path, output_dir: Path):
    with input_path.open(newline="") as handle:
        rows = list(csv.DictReader(handle))
    groups = defaultdict(list)
    for row in rows:
        if row.get("complete", "True").lower() == "true":
            groups[row["workload"]].append(row)
    output_dir.mkdir(parents=True, exist_ok=True)
    for workload, group in sorted(groups.items()):
        for metric, ylabel, formatter in (("throughput", "Throughput (commits/s)", THROUGHPUT_FORMATTER), ("abort_rate", "Abort rate", ABORT_FORMATTER)):
            fig, ax = plt.subplots(figsize=(5.6, 3.8), constrained_layout=True)
            for protocol, (color, marker) in STYLES.items():
                points = sorted((int(r["hwcc_capacity_mib"]), float(r[metric])) for r in group if r["protocol_label"] == protocol and r.get(metric) not in (None, ""))
                if points:
                    ax.plot([x for x, _ in points], [y for _, y in points], marker=marker, color=color, label=protocol)
            ax.set_xscale("log", base=2); ax.set_xticks(CAPACITIES); ax.set_xticklabels([str(x) for x in CAPACITIES])
            ax.set_xlabel("HWcc capacity (MiB)"); ax.set_ylabel(ylabel); ax.set_title(f"{workload}: {metric.replace('_', ' ')}"); ax.grid(axis="y")
            ax.yaxis.set_major_formatter(formatter); ax.legend(); fig.savefig(output_dir / f"{workload}_{metric}.pdf"); plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=Path("results/parsed/pasha_hwcc_capacity/pasha_hwcc_capacity.csv"))
    parser.add_argument("--output-dir", type=Path, default=Path("results/figures/pasha_hwcc_capacity"))
    args = parser.parse_args(); plot(args.input, args.output_dir)


if __name__ == "__main__":
    main()
