"""Generate PDF figures for the parsed HCR-capacity experiment."""

import argparse
import csv
import os
from collections import defaultdict
from pathlib import Path

os.environ.setdefault("MPLCONFIGDIR", "/tmp/matplotlib")
from scripts.plot.common import ABORT_FORMATTER, THROUGHPUT_FORMATTER
import matplotlib.pyplot as plt


CAPACITIES = (512, 2048, 8192, 32768, 131072, 524288, 2097152, 8388608)
PROTOCOLS = ("Sundial", "Tigon", "Gradus")
WORKLOADS = ("tpcc", "ycsb_r100", "ycsb_r95", "ycsb_r50_w50", "ycsb_w100")
PROTOCOL_STYLES = {
    "Sundial": {"color": "#009e73", "marker": "^"},
    "Tigon": {"color": "#000000", "marker": "s"},
    "Gradus": {"color": "#d55e00", "marker": "o"},
}


def load(path: Path) -> list[dict]:
    with path.open(newline="") as handle:
        return list(csv.DictReader(handle))


def plot(rows: list[dict], output_dir: Path) -> None:
    # Only complete configuration aggregates are plotted; incomplete rows stay
    # in the CSV for auditing but must not create misleading partial curves.
    rows = [row for row in rows if row.get("complete", "True").lower() == "true"]
    groups = defaultdict(list)
    for row in rows:
        if row.get("workload") in WORKLOADS and row.get("protocol_label") in PROTOCOLS:
            groups[row["workload"]].append(row)
    output_dir.mkdir(parents=True, exist_ok=True)
    for workload, group in sorted(groups.items()):
        for metric, ylabel, formatter in (
            ("throughput", "Throughput (commits/s)", THROUGHPUT_FORMATTER),
            ("abort_rate", "Abort rate", ABORT_FORMATTER),
        ):
            fig, ax = plt.subplots(figsize=(5.4, 3.8), constrained_layout=True)
            for protocol in PROTOCOLS:
                points = sorted(
                    (int(row["hcr_capacity"]), float(row[metric]))
                    for row in group
                    if row["protocol_label"] == protocol
                    and row.get("hcr_capacity") not in (None, "")
                    and row.get(metric) not in (None, "")
                )
                if not points:
                    continue
                style = PROTOCOL_STYLES[protocol]
                ax.plot([x for x, _ in points], [y for _, y in points],
                        marker=style["marker"], color=style["color"], label=protocol)
            ax.set_xscale("log", base=2)
            ax.set_xticks(CAPACITIES)
            ax.set_xticklabels([str(value) for value in CAPACITIES], rotation=45, ha="right")
            ax.set_xlabel("HCR capacity (records)")
            ax.grid(axis="y")
            ax.set_ylabel(ylabel)
            ax.yaxis.set_major_formatter(formatter)
            ax.set_title(f"{workload}: {metric.replace('_', ' ')}")
            ax.legend()
            fig.savefig(output_dir / f"{workload}_{metric}.pdf")
            plt.close(fig)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=Path("results/parsed/e2e_hcr_capacity/e2e_hcr_capacity.csv"))
    parser.add_argument("--output-dir", type=Path, default=Path("results/figures/e2e_hcr_capacity"))
    args = parser.parse_args()
    plot(load(args.input), args.output_dir)
    print(f"wrote figures to {args.output_dir}")


if __name__ == "__main__":
    main()
