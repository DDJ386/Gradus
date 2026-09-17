"""Plot Tigon working-set experiment throughput."""

import argparse
import csv
import os
from collections import defaultdict
from pathlib import Path

os.environ.setdefault("MPLCONFIGDIR", "/tmp/matplotlib")
import matplotlib.pyplot as plt
from scripts.plot.common import THROUGHPUT_FORMATTER

STYLES = {"Tigon": ("#0072b2", "o"), "Tigon+": ("#d55e00", "s")}


def plot(input_path, output_dir):
    with input_path.open(newline="") as handle:
        rows = list(csv.DictReader(handle))
    groups = defaultdict(list)
    for row in rows:
        if row.get("complete", "True").lower() == "true":
            groups[row["workload"]].append(row)
    output_dir.mkdir(parents=True, exist_ok=True)
    for workload, group in sorted(groups.items()):
        fig, ax = plt.subplots(figsize=(5.6, 3.8), constrained_layout=True)
        for protocol, (color, marker) in STYLES.items():
            points = sorted((int(r["working_set_size"]), float(r["throughput"])) for r in group
                            if r["protocol_label"] == protocol and r.get("throughput") not in (None, ""))
            if points:
                ax.plot([x for x, _ in points], [y for _, y in points], marker=marker, color=color, label=protocol)
        ax.set_xlabel("Working-set size (records/keys)"); ax.set_ylabel("Throughput (commits/s)")
        ax.grid(axis="y"); ax.yaxis.set_major_formatter(THROUGHPUT_FORMATTER); ax.legend()
        fig.savefig(output_dir / f"{workload}_throughput.pdf"); plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=Path("results/parsed/pasha_working_set/pasha_working_set.csv"))
    parser.add_argument("--output-dir", type=Path, default=Path("results/figures/pasha_working_set"))
    args = parser.parse_args(); plot(args.input, args.output_dir)


if __name__ == "__main__":
    main()
