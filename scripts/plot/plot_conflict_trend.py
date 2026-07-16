#!/usr/bin/env python3

from __future__ import annotations

import os
import re
import statistics
from collections import defaultdict
from pathlib import Path
from typing import Any

os.environ.setdefault("MPLCONFIGDIR", "/tmp/matplotlib")

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.ticker as ticker

from scripts.parse.parse_tpcc import parse_log_files as parse_tpcc_logs
from scripts.parse.parse_ycsb import parse_log_files as parse_ycsb_logs


TPCC_LOG_DIR = "results/logs/tpcc"
YCSB_LOG_DIR = "results/logs/ycsb"
OUTPUT_DIR = Path("results/figures/conflict_trend")

PROTOCOL_STYLE = {
    "hot_occ-cold_occ": ("OCC/OCC", "#0072B2", "o"),
    "hot_occ-cold_2pl": ("OCC/2PL", "#D55E00", "s"),
    "hot_wait_die_2pl-cold_2pl": ("WaitDie/2PL", "#CC79A7", "D"),
    "hot_2pl-cold_2pl": ("2PL/2PL", "#009E73", "^"),
}


def configured_hotset_size(record: Any) -> int:
    if record.gradus_hotset_size is not None:
        return record.gradus_hotset_size
    return record.gradus_hotset_heap_capacity * record.host_num


def size_label(value: int) -> str:
    if value >= 1024 * 1024 and value % (1024 * 1024) == 0:
        return f"{value // (1024 * 1024)}M"
    if value >= 1024 and value % 1024 == 0:
        return f"{value // 1024}K"
    return str(value)


def safe_name(name: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]+", "_", name).strip("_").lower()


def workload_label(record: Any) -> str:
    if hasattr(record, "neworder_ratio"):
        return record.query_type
    return f"{record.query_type}_ro{record.read_only_ratio}_rw{record.read_write_ratio}_co{record.cross_ratio}"


def fixed_key(record: Any) -> tuple:
    return (
        workload_label(record),
        record.host_num,
        record.worker_num,
        record.partition_num,
        configured_hotset_size(record),
        record.gradus_hotset_sample_probability,
        record.gradus_hotset_window_ms,
        record.gradus_hotset_sketch_depth,
        record.gradus_hotset_sample_decay_factor,
    )


def tpcc_x(record: Any) -> tuple[int, str]:
    return record.neworder_ratio + record.payment_ratio, f"{record.neworder_ratio}/{record.payment_ratio}"


def ycsb_x(record: Any) -> tuple[float, str]:
    return record.zipf_theta, f"{record.zipf_theta:g}"


def aggregate(records: list[Any], x_func) -> dict[tuple, dict[str, dict[tuple[float, str], tuple[float, float]]]]:
    grouped: dict[tuple, dict[str, dict[tuple[float, str], list[Any]]]] = defaultdict(
        lambda: defaultdict(lambda: defaultdict(list))
    )
    for record in records:
        grouped[fixed_key(record)][record.protocol][x_func(record)].append(record)

    result: dict[tuple, dict[str, dict[tuple[float, str], tuple[float, float]]]] = defaultdict(dict)
    for key, protocol_groups in grouped.items():
        for protocol, x_groups in protocol_groups.items():
            result[key][protocol] = {}
            for x_value, host_records in x_groups.items():
                throughput = sum(record.throughput for record in host_records)
                abort_rate = statistics.mean(record.abort_rate for record in host_records) * 100.0
                result[key][protocol][x_value] = (throughput, abort_rate)
    return result


def plot_group(benchmark: str, key: tuple, data: dict[str, dict[tuple[float, str], tuple[float, float]]]) -> None:
    query_type, host_num, worker_num, partition_num, hotset_size, *_ = key
    x_values = sorted({x_value for protocol_data in data.values() for x_value in protocol_data})
    if not x_values:
        return

    fig, ax_throughput = plt.subplots(figsize=(8.0, 4.2), constrained_layout=True)
    ax_abort = ax_throughput.twinx()

    for protocol in sorted(data):
        label, color, marker = PROTOCOL_STYLE.get(protocol, (protocol, None, "o"))
        points = [(x_value, data[protocol][x_value]) for x_value in x_values if x_value in data[protocol]]
        if not points:
            continue
        xs = [x_value[0] for x_value, _metrics in points]
        throughput = [metrics[0] for _x_value, metrics in points]
        abort_rate = [metrics[1] for _x_value, metrics in points]
        ax_throughput.plot(xs, throughput, color=color, marker=marker, linewidth=2.0, label=f"{label} throughput")
        ax_abort.plot(xs, abort_rate, color=color, marker=marker, linestyle="--", linewidth=1.8, label=f"{label} abort")

    ax_throughput.set_ylabel("Throughput")
    ax_abort.set_ylabel("Abort Rate (%)")
    ax_throughput.yaxis.set_major_formatter(ticker.FuncFormatter(lambda value, _pos: f"{value / 1000:.0f}K"))
    ax_abort.yaxis.set_major_formatter(ticker.FuncFormatter(lambda value, _pos: f"{value:.0f}%"))

    ax_throughput.set_xticks([x_value[0] for x_value in x_values])
    ax_throughput.set_xticklabels([x_value[1] for x_value in x_values])
    ax_throughput.set_xlabel("Remote Ratio" if benchmark == "tpcc" else "Zipf Theta")
    ax_throughput.grid(axis="y")

    handles1, labels1 = ax_throughput.get_legend_handles_labels()
    handles2, labels2 = ax_abort.get_legend_handles_labels()
    ax_throughput.legend(handles1 + handles2, labels1 + labels2, ncol=2, fontsize=8, frameon=False)

    title = f"{benchmark.upper()} {query_type} hotset {size_label(hotset_size)} h{host_num} w{worker_num} p{partition_num}"
    ax_throughput.set_title(title)
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    fig.savefig(OUTPUT_DIR / f"{safe_name(title)}.pdf", bbox_inches="tight")
    plt.close(fig)


def main() -> None:
    if Path(TPCC_LOG_DIR).exists():
        for key, data in aggregate(parse_tpcc_logs(TPCC_LOG_DIR), tpcc_x).items():
            plot_group("tpcc", key, data)
    if Path(YCSB_LOG_DIR).exists():
        for key, data in aggregate(parse_ycsb_logs(YCSB_LOG_DIR), ycsb_x).items():
            plot_group("ycsb", key, data)


if __name__ == "__main__":
    main()
