"""Plot throughput for the contention sweep."""

import argparse
import csv
import os
from pathlib import Path

os.environ.setdefault("MPLCONFIGDIR", "/tmp/matplotlib")

import matplotlib.pyplot as plt

VARIANT_ORDER = ("ownership", "anycast", "hotset")
STYLES = {
    "ownership": ("#4c78a8", "^", "Ownership"),
    "anycast": ("#e45756", "s", "Ownership + Anycast"),
    "hotset": ("#f58518", "o", "Ownership + Anycast + Hotset"),
}


def load(path):
    with path.open(newline="") as handle:
        return list(csv.DictReader(handle))


def plot(rows, output_dir):
    rows = [row for row in rows if row.get("complete", "True").lower() == "true"]
    output_dir.mkdir(parents=True, exist_ok=True)
    if not rows:
        return
    figures = (
        ("throughput", "Throughput (commits/s)", "contention_throughput.pdf"),
        ("message_wait", "Average message wait (us)", "contention_message_wait.pdf"),
        ("hotset_occupancy", "Hotset occupancy", "contention_hotset_occupancy.pdf"),
        ("access_with_req_rate", "Accesses requiring ownership request", "contention_request_rate.pdf"),
    )
    for metric, ylabel, filename in figures:
        fig, ax = plt.subplots(figsize=(6.2, 4.0), constrained_layout=True)
        for slug in VARIANT_ORDER:
            values = sorted((row for row in rows
                             if row["variant_slug"] == slug and row.get(metric) not in (None, "")),
                            key=lambda row: int(row["contention_ratio"]))
            if not values:
                continue
            color, marker, label = STYLES[slug]
            x = [int(row["contention_ratio"]) for row in values]
            y = [float(row[metric]) for row in values]
            errors = [float(row.get(f"{metric}_repeat_stddev") or 0) for row in values]
            ax.errorbar(x, y, yerr=errors, marker=marker, color=color, capsize=3, label=label)
        ax.set_xlabel("Cross-host access ratio (%)")
        ax.set_ylabel(ylabel)
        if metric == "hotset_occupancy":
            ax.set_ylim(0, 1)
        if metric == "access_with_req_rate":
            ax.set_ylim(bottom=0)
        ax.grid(True, alpha=0.3); ax.legend()
        fig.savefig(output_dir / filename, bbox_inches="tight")
        plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=Path("results/parsed/contention/contention.csv"))
    parser.add_argument("--output-dir", type=Path, default=Path("results/figures/contention"))
    args = parser.parse_args()
    plot(load(args.input), args.output_dir)
    print(f"wrote figures to {args.output_dir}")


if __name__ == "__main__":
    main()
