#!/usr/bin/env python3

from __future__ import annotations

import argparse
import math
import os
import re
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, Sequence
from unicodedata import digit

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.ticker as ticker


matplotlib.rcParams["pdf.fonttype"] = 42
matplotlib.rcParams["ps.fonttype"] = 42
plt.rcParams["font.size"] = 14


DEFAULT_PLOT = {
    "markersize": 8.0,
    "markeredgewidth": 2.0,
    "markevery": 1,
    "linewidth": 2.0,
}

PROTOCOL_STYLE = {
    "TwoPLPasha": {"color": "#000000", "marker": "s", "label": "TwoPLPasha"},
    "Gradus": {"color": "#4372c4", "marker": "^", "label": "Gradus"},
}

LOG_FILE_RE = re.compile(
    r"^(?P<protocol>.+)_hn(?P<host_num>\d+)_pn(?P<partition_num>\d+)_w(?P<worker_num>\d+)_h(?P<host_idx>\d+)_n(?P<neworder_ratio>\d+)_p(?P<payment_ratio>\d+)\.log$"
)

SUMMARY_RE = re.compile(
    r"average commit:\s*(?P<throughput>[^\s,]+).*?abort_rate:\s*(?P<abort_rate>[^\s,]+)"
)


@dataclass(frozen=True)
class TpccRecord:
    protocol: str
    host_num: int
    worker_num: int
    partition_num: int
    host_idx: int
    neworder_ratio: int
    payment_ratio: int
    throughput: float
    abort_rate: float

    @property
    def total_workers(self) -> int:
        return self.host_num * self.worker_num


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Plot TPCC worker/host/ratio sweeps from log files.")
    parser.add_argument("result_root", nargs="?", default="results", help="result root directory")
    parser.add_argument("--log-dir", default=None, help="directory containing TPCC logs")
    parser.add_argument("--output-dir", default=None, help="directory to write figures")
    parser.add_argument("--protocol", action="append", dest="protocols", default=None, help="protocol to include")
    parser.add_argument("--fixed-host-num", type=int, default=None, help="only plot this host_num for the worker sweep")
    parser.add_argument(
        "--fixed-total-workers",
        type=int,
        default=None,
        help="only plot this total worker count for the host sweep",
    )
    parser.add_argument(
        "--ratio-pair",
        action="append",
        dest="ratio_pairs",
        default=None,
        help="fixed (neworder,payment) ratio pair in form N,P; can be repeated",
    )
    return parser.parse_args()


def parse_log_file(log_path: Path) -> TpccRecord | None:
    match = LOG_FILE_RE.match(log_path.name)
    if match is None:
        return None

    protocol = match.group("protocol")
    host_num = int(match.group("host_num"))
    partition_num = int(match.group("partition_num"))
    worker_num = int(match.group("worker_num"))
    host_idx = int(match.group("host_idx"))
    neworder_ratio = int(match.group("neworder_ratio"))
    payment_ratio = int(match.group("payment_ratio"))

    summary_line = None
    with log_path.open("r", errors="ignore") as handle:
        for line in handle:
            if "average commit:" in line and "abort_rate:" in line:
                summary_line = line.strip()

    if summary_line is None:
        return None

    summary_match = SUMMARY_RE.search(summary_line)
    if summary_match is None:
        return None

    try:
        throughput = float(summary_match.group("throughput"))
        abort_rate = float(summary_match.group("abort_rate"))
    except ValueError:
        return None

    if not math.isfinite(throughput) or not math.isfinite(abort_rate):
        return None

    return TpccRecord(
        protocol=protocol,
        host_num=host_num,
        worker_num=worker_num,
        partition_num=partition_num,
        host_idx=host_idx,
        neworder_ratio=neworder_ratio,
        payment_ratio=payment_ratio,
        throughput=throughput,
        abort_rate=abort_rate,
    )


def load_records(log_dir: Path, protocols: Iterable[str] | None) -> list[TpccRecord]:
    protocol_filter = set(protocols) if protocols is not None else None
    records: list[TpccRecord] = []

    if not log_dir.exists():
        raise FileNotFoundError(f"log directory not found: {log_dir}")

    candidates = sorted(log_dir.glob("*.log"))
    grouped: dict[tuple[str, int, int, int, int, int, int], list[TpccRecord]] = defaultdict(list)

    for log_path in candidates:
        record = parse_log_file(log_path)
        if record is None:
            continue
        if protocol_filter is not None and record.protocol not in protocol_filter:
            continue
        key = (
            record.protocol,
            record.host_num,
            record.worker_num,
            record.partition_num,
            record.neworder_ratio,
            record.payment_ratio,
            record.total_workers,
        )
        grouped[key].append(record)

    for key_records in grouped.values():
        selected = sorted(key_records, key=lambda item: item.host_idx)
        preferred = next((item for item in selected if item.host_idx == 0), selected[0])
        records.append(preferred)

    return sorted(records, key=lambda item: (item.protocol, item.host_num, item.worker_num, item.host_idx))


def y_throughput_formatter_() -> ticker.FuncFormatter:
    return ticker.FuncFormatter(lambda value, _pos: f"{value/1000:,.0f}K" if value != 0 else "0")


def y_abort_formatter_() -> ticker.FuncFormatter:
    return ticker.FuncFormatter(lambda value, _pos: f"{value:.0f}%" if value != 0 else "0")

y_throughput_formatter = ticker.FuncFormatter(lambda value, _pos: f"{value/1000:,.0f}K" if value != 0 else "0")
y_abort_formatter = ticker.FuncFormatter(lambda value, _pos: f"{value:.0f}%" if value != 0 else "0")

def plot(
        title: str,
        x_label: str,
        y_label: str,
        x_values: Sequence[int|float],
        y_values: Sequence[tuple[Sequence[int|float], str]],
        output_path: str|os.PathLike,
):
    os.makedirs(output_path, exist_ok=True)
    output_path = Path(output_path)/(title.replace(" ", "_").lower() + ".pdf")
    fig, ax = plt.subplots(figsize=(6.4, 4.8), constrained_layout=True)
    for y_value, label in y_values:
        ax.plot(x_values, y_value, marker="o", markersize=8.0, markeredgewidth=2.0, linewidth=2.0, label=label)
    ax.set_title(title)
    ax.set_xlabel(x_label)
    ax.set_ylabel(y_label)
    ax.grid(axis="y")
    ax.legend()
    ax.yaxis.set_major_formatter(y_throughput_formatter)
    fig.savefig(output_path, format="pdf", bbox_inches="tight")

    plt.close(fig)


def plot_two_panel(
    title: str,
    x_label: str,
    x_values: list[int],
    throughput_series: dict[str, list[tuple[int, float]]],
    abort_series: dict[str, list[tuple[int, float]]],
    output_path: Path,
    x_tick_labels: list[str] | None = None,
) -> None:
    fig, axes = plt.subplots(nrows=1, ncols=2, figsize=(9.5, 3.4), constrained_layout=True)

    axes[0].set_title("Throughput")
    axes[1].set_title("Abort Rate")
    axes[0].set_xlabel(x_label)
    axes[1].set_xlabel(x_label)
    axes[0].set_ylabel("Average Commit (txns/sec)")
    axes[1].set_ylabel("Abort Rate (%)")

    all_throughput = [value for series in throughput_series.values() for _, value in series]
    all_abort = [value for series in abort_series.values() for _, value in series]

    if all_throughput:
        max_throughput = max(all_throughput)
        axes[0].set_ylim(0, math.ceil(max_throughput / 200000.0) * 200000.0 if max_throughput > 0 else 1)
    if all_abort:
        max_abort = max(all_abort)
        axes[1].set_ylim(0, min(100.0, math.ceil(max_abort / 5.0) * 5.0 if max_abort > 0 else 1))

    axes[0].yaxis.set_major_formatter(y_throughput_formatter_())
    axes[1].yaxis.set_major_formatter(y_abort_formatter_())

    for protocol, series in throughput_series.items():
        if not series:
            continue
        style = PROTOCOL_STYLE.get(protocol, {"color": None, "marker": "o", "label": protocol})
        xs = [x for x, _ in series]
        ys = [y for _, y in series]
        axes[0].plot(xs, ys, label=style["label"], color=style["color"], marker=style["marker"], **DEFAULT_PLOT)

    for protocol, series in abort_series.items():
        if not series:
            continue
        style = PROTOCOL_STYLE.get(protocol, {"color": None, "marker": "o", "label": protocol})
        xs = [x for x, _ in series]
        ys = [y for _, y in series]
        axes[1].plot(xs, ys, label=style["label"], color=style["color"], marker=style["marker"], **DEFAULT_PLOT)

    for axis in axes:
        axis.grid(axis="y")
        axis.set_xticks(x_values)
        if x_tick_labels is not None:
            axis.set_xticklabels(x_tick_labels)

    legend = axes[0].legend(loc="upper center", bbox_to_anchor=(1.05, 1.27), ncol=2, frameon=False)
    legend.set_title(None)
    fig.suptitle(title, y=1.08)
    fig.savefig(output_path, format="pdf", bbox_inches="tight")
    plt.close(fig)


def build_series(records: list[TpccRecord], x_key: str) -> tuple[list[int], dict[str, list[tuple[int, float]]], dict[str, list[tuple[int, float]]]]:
    protocols = sorted({record.protocol for record in records})
    x_values = sorted({getattr(record, x_key) for record in records})

    throughput_series: dict[str, list[tuple[int, float]]] = {protocol: [] for protocol in protocols}
    abort_series: dict[str, list[tuple[int, float]]] = {protocol: [] for protocol in protocols}

    for protocol in protocols:
        protocol_records = [record for record in records if record.protocol == protocol]
        for x_value in x_values:
            chosen = next((record for record in protocol_records if getattr(record, x_key) == x_value), None)
            if chosen is None:
                continue
            throughput_series[protocol].append((x_value, chosen.throughput))
            abort_series[protocol].append((x_value, chosen.abort_rate * 100.0))

    return x_values, throughput_series, abort_series


def build_pair_series(
    records: list[TpccRecord],
) -> tuple[list[int], list[str], dict[str, list[tuple[int, float]]], dict[str, list[tuple[int, float]]]]:
    """Build a categorical x-axis over unique (host_num, worker_num) pairs.

    Important: x positions must be shared across protocols so that different protocol
    series are comparable at the same (host_num, worker_num).
    """

    protocols = sorted({record.protocol for record in records})
    pairs = sorted({(record.host_num, record.worker_num) for record in records})

    x_values = list(range(len(pairs)))
    x_labels = [f"{host_num}×{worker_num}" for host_num, worker_num in pairs]

    by_protocol_pair: dict[tuple[str, int, int], TpccRecord] = {}
    for record in records:
        key = (record.protocol, record.host_num, record.worker_num)
        by_protocol_pair[key] = record

    throughput_series: dict[str, list[tuple[int, float]]] = {protocol: [] for protocol in protocols}
    abort_series: dict[str, list[tuple[int, float]]] = {protocol: [] for protocol in protocols}

    for position, (host_num, worker_num) in enumerate(pairs):
        for protocol in protocols:
            record = by_protocol_pair.get((protocol, host_num, worker_num))
            if record is None:
                continue
            throughput_series[protocol].append((position, record.throughput))
            abort_series[protocol].append((position, record.abort_rate * 100.0))

    return x_values, x_labels, throughput_series, abort_series


def unique_groups(records: list[TpccRecord], key_name: str) -> list[int]:
    return sorted({getattr(record, key_name) for record in records})


def records_for_fixed_host(records: list[TpccRecord], fixed_host_num: int) -> list[TpccRecord]:
    filtered = [record for record in records if record.host_num == fixed_host_num]
    if not filtered:
        raise ValueError(f"no TPCC logs found for host_num={fixed_host_num}")
    return filtered


def records_for_fixed_total_workers(records: list[TpccRecord], fixed_total_workers: int) -> list[TpccRecord]:
    filtered = [record for record in records if record.total_workers == fixed_total_workers]
    if not filtered:
        raise ValueError(f"no TPCC logs found for total_workers={fixed_total_workers}")
    return filtered


def pick_default_total_workers(records: list[TpccRecord]) -> int:
    by_total: dict[int, list[TpccRecord]] = defaultdict(list)
    for record in records:
        by_total[record.total_workers].append(record)

    viable = [total for total, group in by_total.items() if len({item.host_num for item in group}) >= 2]
    if not viable:
        raise ValueError("no total worker group has at least two host_num values")
    return max(viable)


def parse_ratio_pair(raw: str) -> tuple[int, int]:
    tokens = [token.strip() for token in raw.split(",")]
    if len(tokens) != 2:
        raise ValueError(f"invalid ratio pair '{raw}', expected format N,P")
    return int(tokens[0]), int(tokens[1])


def select_ratio_targets(records: list[TpccRecord], requested: list[str] | None) -> list[tuple[int, int]]:
    available = sorted({(record.neworder_ratio, record.payment_ratio) for record in records})
    if requested:
        parsed = [parse_ratio_pair(raw) for raw in requested]
        missing = [pair for pair in parsed if pair not in available]
        if missing:
            missing_text = ", ".join([f"n{n}_p{p}" for n, p in missing])
            raise ValueError(f"requested ratio pair(s) not found in logs: {missing_text}")
        return parsed

    preferred = [(0, 0), (10, 15)]
    selected = [pair for pair in preferred if pair in available]
    if selected:
        return selected
    return available


def main() -> None:
    args = parse_args()

    result_root = Path(args.result_root)
    log_dir = Path(args.log_dir) if args.log_dir is not None else result_root / "logs" / "tpcc"
    output_dir = Path(args.output_dir) if args.output_dir is not None else result_root / "figures" / "tpcc"
    output_dir.mkdir(parents=True, exist_ok=True)

    records = load_records(log_dir, args.protocols)
    if not records:
        raise ValueError(f"no TPCC summary logs found in {log_dir}")

    ratio_targets = select_ratio_targets(records, args.ratio_pairs)
    for neworder_ratio, payment_ratio in ratio_targets:
        ratio_records = [
            record
            for record in records
            if record.neworder_ratio == neworder_ratio and record.payment_ratio == payment_ratio
        ]
        ratio_tag = f"n{neworder_ratio}_p{payment_ratio}"

        fixed_host_nums = (
            [args.fixed_host_num] if args.fixed_host_num is not None else unique_groups(ratio_records, "host_num")
        )
        for fixed_host_num in fixed_host_nums:
            host_records = records_for_fixed_host(ratio_records, fixed_host_num)
            x_values, throughput_series, abort_series = build_series(host_records, "worker_num")
            plot_two_panel(
                title=f"TPCC Worker Sweep (host_num={fixed_host_num}, {ratio_tag})",
                x_label="Worker Num",
                x_values=x_values,
                throughput_series=throughput_series,
                abort_series=abort_series,
                output_path=output_dir / f"tpcc_fixed_hostnum_h{fixed_host_num}_{ratio_tag}.pdf",
            )

        total_workers_targets: list[int]
        if args.fixed_total_workers is not None:
            total_workers_targets = [args.fixed_total_workers]
        else:
            total_workers_targets = [
                total_workers
                for total_workers in unique_groups(ratio_records, "total_workers")
                if len({record.host_num for record in ratio_records if record.total_workers == total_workers}) >= 2
            ]
            if not total_workers_targets:
                total_workers_targets = [pick_default_total_workers(ratio_records)]

        for fixed_total_workers in total_workers_targets:
            worker_records = records_for_fixed_total_workers(ratio_records, fixed_total_workers)
            x_values, x_labels, throughput_series, abort_series = build_pair_series(worker_records)
            plot_two_panel(
                title=f"TPCC Host Sweep (total_workers={fixed_total_workers}, {ratio_tag})",
                x_label="(host_num, worker_num)",
                x_values=x_values,
                x_tick_labels=x_labels,
                throughput_series=throughput_series,
                abort_series=abort_series,
                output_path=output_dir / f"tpcc_fixed_totalworkers_w{fixed_total_workers}_{ratio_tag}.pdf",
            )

    print(f"Generated TPCC figures under {output_dir}")


if __name__ == "__main__":
    main()
