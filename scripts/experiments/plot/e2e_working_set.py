"""Generate separate throughput and abort-rate PDFs for working-set sweeps."""

import argparse
import csv
import os
from collections import defaultdict
from pathlib import Path

os.environ.setdefault("MPLCONFIGDIR", "/tmp/matplotlib")
import matplotlib.pyplot as plt
from scripts.plot.common import ABORT_FORMATTER, THROUGHPUT_FORMATTER

STYLES = {"Sundial": ("#009e73", "^"), "Tigon": ("#000000", "s"), "Gradus": ("#d55e00", "o")}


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
                points = sorted((int(r["working_set_size"]), float(r[metric])) for r in group if r["protocol_label"] == protocol and r.get(metric) not in (None, ""))
                if points:
                    ax.plot([x for x, _ in points], [y for _, y in points], marker=marker, color=color, label=protocol)
            ax.set_xlabel("Working-set size (records/keys)")
            ax.set_ylabel(ylabel); ax.set_title(f"{workload}: {metric.replace('_', ' ')}"); ax.grid(axis="y")
            ax.yaxis.set_major_formatter(formatter); ax.legend()
            fig.savefig(output_dir / f"{workload}_{metric}.pdf"); plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=Path("results/parsed/e2e_working_set/e2e_working_set.csv"))
    parser.add_argument("--output-dir", type=Path, default=Path("results/figures/e2e_working_set"))
    args = parser.parse_args(); plot(args.input, args.output_dir)


if __name__ == "__main__":
    main()
