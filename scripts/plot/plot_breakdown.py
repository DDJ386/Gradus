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

from scripts.parse.parse_tpcc import parse_log_files as parse_tpcc_logs
from scripts.parse.parse_ycsb import parse_log_files as parse_ycsb_logs


TPCC_LOG_DIR = "results/logs/tpcc"
YCSB_LOG_DIR = "results/logs/ycsb"
OUTPUT_DIR = Path("results/figures/breakdown")

RAW_FIELDS = [
    "local_work",
    "local_process",
    "message_wait",
    "acquire_lock",
    "read_validation",
    "insert_prepare",
    "commit_prepare",
    "commit_work",
    "write_back",
    "unlock",
    "persistence",
    "replication",
    "handle_request",
]

BREAKDOWN_FIELDS = [
    ("local_work", "workload"),
    ("local_process", "local_process"),
    ("message_wait", "remote_work"),
    ("acquire_lock", "acquire_lock"),
    ("read_validation", "read_validation"),
    ("insert_prepare", "insert_prepare"),
    ("commit_prepare_other", "prepare_other"),
    ("commit_work_other", "commit_other"),
    ("write_back", "write_back"),
    ("unlock", "unlock"),
    ("persistence", "persistence"),
    ("replication", "replication"),
    ("handle_request", "handle_request"),
]

FIELD_COLORS = {
    "local_work": "#0072B2",
    "local_process": "#56B4E9",
    "message_wait": "#D55E00",
    "acquire_lock": "#009E73",
    "read_validation": "#CC79A7",
    "insert_prepare": "#F0E442",
    "commit_prepare_other": "#4E9A06",
    "commit_work_other": "#4E9A06",
    "write_back": "#E69F00",
    "unlock": "#8E6BBE",
    "persistence": "#6A3D9A",
    "replication": "#A6761D",
    "handle_request": "#CC79A7",
}

LABEL_MIN_VALUE = 0.30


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


def protocol_label(protocol: str) -> str:
    labels = {
        "hot_occ-cold_occ": "OCC/OCC",
        "hot_occ-cold-occ": "OCC/OCC",
        "hot_occ-cold_2pl": "OCC/2PL",
        "hot_wait_die_2pl-cold_2pl": "WaitDie/2PL",
        "hot_2pl-cold_2pl": "2PL/2PL",
    }
    return labels.get(protocol, protocol)


def label_time(value: float) -> str:
    if value >= 10.0:
        return f"{value:.1f}"
    if value >= 1.0:
        return f"{value:.2f}"
    return f"{value:.3f}"


def text_color(hex_color: str) -> str:
    rgb = [int(hex_color[index : index + 2], 16) / 255.0 for index in (1, 3, 5)]
    luminance = 0.2126 * rgb[0] + 0.7152 * rgb[1] + 0.0722 * rgb[2]
    return "black" if luminance > 0.55 else "white"


def value_or_zero(value: float | None) -> float:
    if value is None or math.isnan(value):
        return 0.0
    return value


def residual(total: float | None, *parts: float | None) -> float:
    return max(0.0, value_or_zero(total) - sum(value_or_zero(part) for part in parts))


def breakdown_values(metrics: dict[str, float]) -> dict[str, float]:
    return {
        "local_work": value_or_zero(metrics.get("local_work")),
        "local_process": value_or_zero(metrics.get("local_process")),
        "message_wait": value_or_zero(metrics.get("message_wait")),
        "acquire_lock": value_or_zero(metrics.get("acquire_lock")),
        "read_validation": value_or_zero(metrics.get("read_validation")),
        "insert_prepare": value_or_zero(metrics.get("insert_prepare")),
        "commit_prepare_other": residual(
            metrics.get("commit_prepare"),
            metrics.get("acquire_lock"),
            metrics.get("read_validation"),
            metrics.get("insert_prepare"),
        ),
        "commit_work_other": residual(metrics.get("commit_work"), metrics.get("write_back"), metrics.get("unlock")),
        "write_back": value_or_zero(metrics.get("write_back")),
        "unlock": value_or_zero(metrics.get("unlock")),
        "persistence": value_or_zero(metrics.get("persistence")),
        "replication": value_or_zero(metrics.get("replication")),
        "handle_request": value_or_zero(metrics.get("handle_request")),
    }


def workload_label(record: Any) -> str:
    if hasattr(record, "neworder_ratio"):
        return f"{record.query_type}_n{record.neworder_ratio}_p{record.payment_ratio}"
    return (
        f"{record.query_type}_ro{record.read_only_ratio}_rw{record.read_write_ratio}"
        f"_co{record.cross_ratio}_z{record.zipf_theta:g}"
    )


def group_key(benchmark: str, record: Any) -> tuple:
    return (
        benchmark,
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


def aggregate(records: list[tuple[str, Any]]) -> dict[tuple, dict[str, dict[str, float]]]:
    grouped: dict[tuple, dict[str, list[Any]]] = defaultdict(lambda: defaultdict(list))
    for benchmark, record in records:
        grouped[group_key(benchmark, record)][record.protocol].append(record)

    result: dict[tuple, dict[str, dict[str, float]]] = defaultdict(dict)
    for key, protocols in grouped.items():
        for protocol, host_records in protocols.items():
            result[key][protocol] = {}
            for field in RAW_FIELDS:
                values = [getattr(record, field) for record in host_records if getattr(record, field) is not None]
                result[key][protocol][field] = statistics.mean(values) if values else math.nan
    return result


def plot_group(key: tuple, protocol_data: dict[str, dict[str, float]]) -> None:
    benchmark, workload, host_num, worker_num, partition_num, hotset_size, *_ = key
    protocols = sorted(protocol_data)
    labels = [protocol_label(protocol) for protocol in protocols]

    fig, ax = plt.subplots(figsize=(9.5, 4.5), constrained_layout=True)
    bottoms = [0.0] * len(protocols)
    x_positions = list(range(len(protocols)))
    plotted_data = {protocol: breakdown_values(protocol_data[protocol]) for protocol in protocols}
    for field, label in BREAKDOWN_FIELDS:
        clean_values = [plotted_data[protocol][field] for protocol in protocols]
        color = FIELD_COLORS[field]
        ax.bar(labels, clean_values, bottom=bottoms, label=label, color=color, edgecolor="white", linewidth=0.8)
        for x, value, bottom in zip(x_positions, clean_values, bottoms):
            if value < LABEL_MIN_VALUE:
                continue
            ax.text(
                x,
                bottom + value / 2.0,
                label_time(value),
                ha="center",
                va="center",
                fontsize=7,
                color=text_color(color),
            )
        bottoms = [base + value for base, value in zip(bottoms, clean_values)]

    ax.set_ylabel("Average Time (us)")
    ax.set_axisbelow(True)
    ax.margins(y=0.08)
    ax.grid(axis="y")
    ax.legend(ncol=5, fontsize=7, frameon=False)
    title = f"{benchmark.upper()} {workload} hotset {size_label(hotset_size)} h{host_num} w{worker_num} p{partition_num}"
    ax.set_title(title)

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
