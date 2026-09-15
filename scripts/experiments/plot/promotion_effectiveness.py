"""Plot Gradus promotion throughput and local-DRAM hit ratio."""

import argparse
import csv
import os
from pathlib import Path

os.environ.setdefault("MPLCONFIGDIR", "/tmp/matplotlib")

import matplotlib.pyplot as plt

from scripts.experiments.run.promotion_effectiveness import VARIANTS
from scripts.plot.common import THROUGHPUT_FORMATTER

STYLES = {"no_promotion": ("#4c78a8", "s"), "promotion": ("#d55e00", "o")}


def load(path):
    with path.open(newline="") as handle:
        return list(csv.DictReader(handle))


def plot(rows, output_dir):
    rows = [row for row in rows if row.get("complete", "True").lower() == "true"]
    if not rows:
        return
    output_dir.mkdir(parents=True, exist_ok=True)
    labels = {variant.slug: variant.label for variant in VARIANTS}

    fig, ax = plt.subplots(figsize=(5.8, 3.9), constrained_layout=True)
    for variant in VARIANTS:
        points = sorted((float(row["locality_parameter"]), float(row["throughput"]),
                         float(row.get("throughput_repeat_stddev") or 0))
                        for row in rows if row["variant_slug"] == variant.slug)
        if points:
            color, marker = STYLES[variant.slug]
            ax.errorbar([x for x, _, _ in points], [y for _, y, _ in points],
                        yerr=[error for _, _, error in points], color=color, marker=marker,
                        capsize=3, label=labels[variant.slug])
    ax.set_xlabel("Zipf theta")
    ax.set_ylabel("Throughput (commits/s)")
    ax.yaxis.set_major_formatter(THROUGHPUT_FORMATTER)
    ax.grid(axis="y")
    ax.legend()
    fig.savefig(output_dir / "promotion_throughput.pdf", bbox_inches="tight")
    plt.close(fig)

    points = sorted((float(row["locality_parameter"]), float(row["local_dram_hit_ratio"]),
                     float(row.get("local_dram_hit_ratio_repeat_stddev") or 0))
                    for row in rows if row["variant_slug"] == "promotion")
    if points:
        fig, ax = plt.subplots(figsize=(5.8, 3.9), constrained_layout=True)
        ax.errorbar([x for x, _, _ in points], [y for _, y, _ in points],
                    yerr=[error for _, _, error in points], color=STYLES["promotion"][0],
                    marker=STYLES["promotion"][1], capsize=3)
        ax.set_xlabel("Zipf theta")
        ax.set_ylabel("Local DRAM hit ratio")
        ax.set_ylim(0, 1)
        ax.grid(axis="y")
        fig.savefig(output_dir / "promotion_local_dram_hit_ratio.pdf", bbox_inches="tight")
        plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path,
                        default=Path("results/parsed/promotion_effectiveness/promotion_effectiveness.csv"))
    parser.add_argument("--output-dir", type=Path,
                        default=Path("results/figures/promotion_effectiveness"))
    args = parser.parse_args()
    plot(load(args.input), args.output_dir)
    print(f"wrote figures to {args.output_dir}")


if __name__ == "__main__":
    main()
