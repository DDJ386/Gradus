"""Merge TwoPLPasha CXL residency samples and draw access-count CDFs."""

import argparse
import csv
import os
from collections import Counter, defaultdict
from pathlib import Path

os.environ.setdefault("MPLCONFIGDIR", "/tmp/matplotlib")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.ticker import LogFormatterMathtext, LogLocator


def configure_log_x_axis(ax):
    """Show useful subdivisions within each decade without overcrowding labels."""
    ax.set_xscale("log")
    ax.xaxis.set_major_locator(LogLocator(base=10, subs=(1.0,)))
    ax.xaxis.set_minor_locator(LogLocator(base=10, subs=(2.0, 5.0)))
    ax.xaxis.set_major_formatter(LogFormatterMathtext(base=10, labelOnlyBase=True))
    ax.xaxis.set_minor_formatter(LogFormatterMathtext(base=10, labelOnlyBase=False))
    ax.tick_params(axis="x", which="minor", labelsize=8)


def save_figure(fig, output: Path):
    fig.savefig(output, dpi=180)
    fig.savefig(output.with_suffix(".pdf"))


def iter_samples(root: Path):
    for path in sorted(root.rglob("host-*.csv")):
        workload = path.parent.parent.name
        budget = path.parent.name.removeprefix("budget_").removesuffix("mib")
        with path.open(newline="") as handle:
            for row in csv.DictReader(handle):
                yield workload, budget, row


def cdf(counter: Counter):
    total = sum(counter.values())
    x = []
    y = []
    cumulative = 0
    for value in sorted(counter):
        cumulative += counter[value]
        x.append(value)
        y.append(cumulative / total)
    return x, y


def draw(counter: Counter, output: Path, title: str):
    if not counter:
        return
    x, y = cdf(counter)
    output.parent.mkdir(parents=True, exist_ok=True)
    fig, ax = plt.subplots(figsize=(4.8, 3.2))
    ax.plot(x, y, linewidth=1.4, antialiased=True)
    ax.set_xlabel("Tuple accesses while resident in CXL")
    ax.set_ylabel("CDF")
    configure_log_x_axis(ax)
    ax.set_xlim(left=1)
    ax.set_ylim(0, 1.02)
    ax.set_title(title)
    ax.grid(axis="y", alpha=0.3)
    fig.tight_layout()
    save_figure(fig, output)
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--plot-only", action="store_true",
                        help="plot from output/merged.csv without rereading raw host CSV files")
    args = parser.parse_args()

    groups = defaultdict(Counter)
    moved_out = defaultdict(Counter)
    merged_path = args.output / "merged.csv"
    args.output.mkdir(parents=True, exist_ok=True)
    if not args.plot_only:
        with merged_path.open("w", newline="") as merged:
            writer = csv.writer(merged)
            writer.writerow(("workload", "budget_mib", "table", "partition", "key",
                             "access_count", "migration_status"))
            for workload, budget, row in iter_samples(args.input):
                value = int(row["access_count"])
                status = row["migration_status"]
                key = (workload, budget)
                if budget == "1":
                    writer.writerow((workload, budget, row["table"], row["partition"], row["key"], value, status))
                    continue
                groups[key][value] += 1
                if status == "moved_out":
                    moved_out[key][value] += 1
                writer.writerow((workload, budget, row["table"], row["partition"], row["key"], value, status))

    for (workload, budget), counter in groups.items():
        draw(counter, args.output / workload / f"budget_{budget}_all.png",
             f"{workload}, hw_cc_budget={budget} MiB")
        draw(moved_out[(workload, budget)], args.output / workload / f"budget_{budget}_moved_out.png",
             f"{workload}, hw_cc_budget={budget} MiB (moved out)")

    for workload in sorted({workload for workload, _ in groups}):
        fig_all, ax_all = plt.subplots(figsize=(5.2, 3.4))
        fig_moved, ax_moved = plt.subplots(figsize=(5.2, 3.4))
        budgets = sorted((budget for w, budget in groups if w == workload), key=float)
        for budget in budgets:
            x, y = cdf(groups[(workload, budget)])
            ax_all.plot(x, y, linewidth=1.3, antialiased=True, label=f"{budget} MiB")
            x, y = cdf(moved_out[(workload, budget)])
            if x:
                ax_moved.plot(x, y, linewidth=1.3, antialiased=True, label=f"{budget} MiB")
        for ax in (ax_all, ax_moved):
            ax.set_xlabel("Tuple accesses while resident in CXL")
            ax.set_ylabel("CDF")
            configure_log_x_axis(ax)
            ax.set_xlim(left=1)
            ax.set_ylim(0, 1.02)
            ax.grid(axis="y", alpha=0.3)
            ax.legend(fontsize=7)
        fig_all.tight_layout(); fig_moved.tight_layout()
        save_figure(fig_all, args.output / f"{workload}_overlay_all.png")
        save_figure(fig_moved, args.output / f"{workload}_overlay_moved_out.png")
        plt.close(fig_all); plt.close(fig_moved)

    plot_combined_all(merged_path, args.output)


def plot_combined_all(merged_path: Path, output_dir: Path):
    workloads = (("tpcc", "TPC-C"), ("ycsb_z099", "YCSB"))
    groups = {
        workload: defaultdict(Counter)
        for workload, _ in workloads
    }
    with merged_path.open(newline="") as handle:
        for row in csv.DictReader(handle):
            if row["workload"] not in groups or row["budget_mib"] == "1":
                continue
            workload = row["workload"]
            budget = row["budget_mib"]
            value = int(row["access_count"])
            groups[workload][budget][value] += 1

    colors = plt.get_cmap("tab10").colors
    with plt.rc_context({
        "font.size": 7,
        "axes.labelsize": 7,
        "axes.titlesize": 7,
        "xtick.labelsize": 7,
        "ytick.labelsize": 7,
        "legend.fontsize": 7,
        "lines.linewidth": 1.1,
    }):
        fig, axes = plt.subplots(1, 2, figsize=(3.5, 2.2), sharex=True, sharey=True)
        for ax, (workload, title) in zip(axes, workloads):
            for color, budget in zip(colors, sorted(groups[workload], key=float)):
                x, y = cdf(groups[workload][budget])
                ax.plot(x, y, color=color, linewidth=1.1, label=f"{budget} MiB")
            configure_log_x_axis(ax)
            ax.set_xlim(left=1)
            ax.set_ylim(0, 1.02)
            ax.set_title(title, fontsize=8, pad=-3)
            ax.grid(axis="y", alpha=0.3, linewidth=0.6)
            ax.tick_params(axis="both", labelsize=7)

        axes[0].set_ylabel("CDF")
        fig.supxlabel("Tuple accesses while resident in CXL", fontsize=7)
        budgets = sorted({budget for workload, _ in workloads for budget in groups[workload]}, key=float)
        handles = [Line2D([0], [0], color=colors[i], linewidth=1.1,
                          label=f"{budget} MiB")
                   for i, budget in enumerate(budgets)]
        labels = [handle.get_label() for handle in handles]
        budget_legend = fig.legend(handles, labels, loc="upper center", ncol=5, frameon=False,
                                   fontsize=7, handlelength=1.1, columnspacing=0.5,
                                   bbox_to_anchor=(0.5, 1.03))
        fig.add_artist(budget_legend)
        fig.subplots_adjust(left=0.15, right=0.99, bottom=0.29, top=0.80, wspace=0.12)
        output_dir.mkdir(parents=True, exist_ok=True)
        fig.savefig(output_dir / "cxl_tuple_access_cdf_combined_all.pdf")
        plt.close(fig)


if __name__ == "__main__":
    main()
