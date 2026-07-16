#!/usr/bin/env python3

from __future__ import annotations

import math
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
OUTPUT_DIR = Path("results/figures/hotset_size")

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
        return f"{record.query_type}_n{record.neworder_ratio}_p{record.payment_ratio}"
    return (
        f"{record.query_type}_ro{record.read_only_ratio}_rw{record.read_write_ratio}"
        f"_co{record.cross_ratio}_z{record.zipf_theta:g}"
    )


def fixed_config_key(benchmark: str, record: Any) -> tuple:
    return (
        benchmark,
        workload_label(record),
        record.host_num,
        record.worker_num,
        record.partition_num,
        record.gradus_hotset_sample_probability,
        record.gradus_hotset_window_ms,
        record.gradus_hotset_sketch_depth,
        record.gradus_hotset_sample_decay_factor,
    )


def aggregate(records: list[tuple[str, Any]]) -> dict[tuple, dict[str, dict[int, tuple[float, float]]]]:
    groups: dict[tuple, dict[str, dict[int, list[Any]]]] = defaultdict(lambda: defaultdict(lambda: defaultdict(list)))
    for benchmark, record in records:
        groups[fixed_config_key(benchmark, record)][record.protocol][configured_hotset_size(record)].append(record)

    result: dict[tuple, dict[str, dict[int, tuple[float, float]]]] = defaultdict(dict)
    for key, protocols in groups.items():
        for protocol, sizes in protocols.items():
            result[key][protocol] = {}
            for hotset_size, host_records in sizes.items():
                throughput = sum(record.throughput for record in host_records)
                rates = [
                    record.distributed_transaction_rate
                    for record in host_records
                    if record.distributed_transaction_rate is not None
                ]
                rate = statistics.mean(rates) if rates else math.nan
                result[key][protocol][hotset_size] = (throughput, rate)
    return result


def plot_group(key: tuple, protocol_data: dict[str, dict[int, tuple[float, float]]]) -> None:
    benchmark, workload, host_num, worker_num, partition_num, *_ = key
    hotset_sizes = sorted({size for data in protocol_data.values() for size in data})
    if not hotset_sizes:
        return

    fig, axes = plt.subplots(nrows=1, ncols=2, figsize=(9.5, 3.5), constrained_layout=True)
    for protocol, data in sorted(protocol_data.items()):
        label, color, marker = PROTOCOL_STYLE.get(protocol, (protocol, None, "o"))
        points = [(size, data[size]) for size in hotset_sizes if size in data]
        if not points:
            continue
        xs = [size for size, _ in points]
        throughput = [value[0] for _, value in points]
        distributed_rate = [value[1] for _, value in points]
        axes[0].plot(xs, throughput, color=color, marker=marker, label=label)
        axes[1].plot(xs, distributed_rate, color=color, marker=marker, label=label)

    axes[0].set_ylabel("Throughput")
    axes[1].set_ylabel("Distributed Transaction (%)")
    axes[0].yaxis.set_major_formatter(ticker.FuncFormatter(lambda value, _pos: f"{value / 1000:.0f}K"))
    for axis in axes:
        axis.set_xlabel("Hotset Size")
        axis.set_xticks(hotset_sizes)
        axis.set_xticklabels([size_label(size) for size in hotset_sizes], rotation=30, ha="right")
        axis.grid(axis="y")
    axes[0].legend(frameon=False)

    title = f"{benchmark.upper()} {workload} h{host_num} w{worker_num} p{partition_num}"
    fig.suptitle(title)
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    fig.savefig(OUTPUT_DIR / f"{safe_name(title)}.pdf", bbox_inches="tight")
    plt.close(fig)


def load_records() -> list[tuple[str, Any]]:
    records: list[tuple[str, Any]] = []
    if Path(TPCC_LOG_DIR).exists():
        records.extend(("tpcc", record) for record in parse_tpcc_logs(TPCC_LOG_DIR))
    if Path(YCSB_LOG_DIR).exists():
        records.extend(("ycsb", record) for record in parse_ycsb_logs(YCSB_LOG_DIR))
    return records


def main() -> None:
    for key, protocol_data in aggregate(load_records()).items():
        plot_group(key, protocol_data)


if __name__ == "__main__":
    main()
