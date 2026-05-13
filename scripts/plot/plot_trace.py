#!/usr/bin/env python3
import os


import argparse
import csv
import numpy as np

from matplotlib import pyplot as plt, ticker
from dataclasses import dataclass
from pathlib import Path
from enum import Enum
from typing import Iterator, Sequence


class OpType(Enum):
    READ_OP = "R"
    WRITE_OP = "W"


@dataclass(frozen=True)
class TPCCConfig:
    new_order_ratio: int
    payment_ratio: int


@dataclass(frozen=True)
class YCSBConfig:
    read_only_ratio: int
    cross_ratio: int
    zipf_theta: float


@dataclass(frozen=True)
class TraceConfig:
    benchmark: str
    coordinator_num: int
    worker_num: int
    partition_num: int
    protocol: str
    query_type: str

    # image parameters
    track_root: Path
    output_file: Path
    output_format: str
    key_bins: int
    dpi: int

    benchmark_spec: TPCCConfig | YCSBConfig | None = None


class TraceStats:
    @dataclass
    class StatPerTable:
        min_key: int
        max_key: int
        coverage: list[set[int]]

    tables: dict[int, StatPerTable] = {}

    def update(self, ops: np.ndarray, table_ids: np.ndarray, keys: np.ndarray) -> None:
        if keys.size == 0:
            return

        for table_id in np.unique(table_ids):
            table_mask = table_ids == table_id
            table_keys = keys[table_mask]
            if table_keys.size == 0:
                continue

            table_id_int = int(table_id)
            min_key = int(table_keys.min())
            max_key = int(table_keys.max())

            if table_id_int not in self.tables:
                self.tables[table_id_int] = self.StatPerTable(min_key=min_key, max_key=max_key, coverage=list())
                self.tables[table_id_int].coverage.append(set())
            else:
                self.tables[table_id_int].min_key = min(self.tables[table_id_int].min_key, min_key)
                self.tables[table_id_int].max_key = max(self.tables[table_id_int].max_key, max_key)
                self.tables[table_id_int].coverage.append(self.tables[table_id_int].coverage[-1].copy())

            # table_ops = ops[table_mask]
            for key in table_keys:
                self.tables[table_id_int].coverage[-1].add(key)


def parse_args() -> TraceConfig:
    parser = argparse.ArgumentParser(
        description="Plot read/write key-vs-table heatmaps from trace files in results/tracks."
    )
    parser.add_argument("benchmark", help="benchmark name, e.g. tpcc or ycsb")
    parser.add_argument("coordinator_num", type=int, help="coordinator/host count encoded as hn")
    parser.add_argument("worker_num", type=int, help="worker thread count encoded as w")
    parser.add_argument("partition_num", type=int, help="partition count encoded as pn")
    parser.add_argument("query_type", help="query type")
    parser.add_argument("protocol", help="protocol name encoded in the track directory")

    parser.add_argument("--track-root", default="results/tracks", help="trace directory root")
    parser.add_argument("--output-dir", default="results/figures/traces/", help="output directory")

    # image parameters
    parser.add_argument("--key-bins", type=int, default=200, help="number of x-axis bins for keys")
    parser.add_argument("--dpi", type=int, default=200, help="output figure dpi")
    parser.add_argument("--format", default="pdf", choices=("png", "pdf"), help="output figure format")

    # tpcc specific
    parser.add_argument("--new-order-ratio", type=int, default=None, help="TPCC new-order ratio encoded as n")
    parser.add_argument("--payment-ratio", type=int, default=None, help="TPCC payment ratio encoded as p")

    # ycsb specific
    parser.add_argument("--read-only-ratio", type=int, default=None, help="YCSB read-only ratio (0-100)")
    parser.add_argument("--cross-ratio", type=int, default=None, help="YCSB cross-partition ratio (0-100)")
    parser.add_argument("--zipf-theta", type=float, default=None, help="YCSB zipf theta (non-negative)")

    args = parser.parse_args()

    benchmark = args.benchmark.lower()
    if args.key_bins <= 0:
        parser.error("--key-bins must be positive")

    output_file = (
        Path(args.output_dir)
        / f"{benchmark}/{args.protocol}_hn{args.coordinator_num}_pn{args.partition_num}_w{args.worker_num}_{args.query_type}"
    )
    match benchmark:
        case "tpcc":
            if not args.new_order_ratio or not args.payment_ratio:
                parser.error("tpcc requires --new-order-ratio and --payment-ratio")
            output_file = output_file.with_name(output_file.name + f"_n{args.new_order_ratio}_p{args.payment_ratio}")
            benchmark_spec = TPCCConfig(new_order_ratio=args.new_order_ratio, payment_ratio=args.payment_ratio)
        case "ycsb":
            if not args.query_type or not args.read_only_ratio or not args.cross_ratio or not args.zipf_theta:
                parser.error("ycsb requires --query-type, --read-only-ratio, --cross-ratio, and --zipf-theta")
            output_file = output_file.with_name(
                output_file.name + f"_ro{args.read_only_ratio}_co{args.cross_ratio}_z{args.zipf_theta}"
            )
            benchmark_spec = YCSBConfig(
                read_only_ratio=args.read_only_ratio, cross_ratio=args.cross_ratio, zipf_theta=args.zipf_theta
            )
        case _:
            parser.error(f"unsupported benchmark: {args.benchmark}")

    return TraceConfig(
        benchmark=benchmark,
        coordinator_num=args.coordinator_num,
        worker_num=args.worker_num,
        partition_num=args.partition_num,
        protocol=args.protocol,
        query_type=args.query_type,
        track_root=Path(args.track_root),
        output_file=output_file,
        key_bins=args.key_bins,
        dpi=args.dpi,
        output_format=args.format,
        benchmark_spec=benchmark_spec,
    )


def build_track_pattern(config: TraceConfig) -> str:
    match config.benchmark:
        case "tpcc":
            assert isinstance(config.benchmark_spec, TPCCConfig)
            return f"tpcc_{config.protocol}_hn{config.coordinator_num}_pn{config.partition_num}_w{config.worker_num}_{config.query_type}_n{config.benchmark_spec.new_order_ratio}_p{config.benchmark_spec.payment_ratio}"
        case "ycsb":
            assert isinstance(config.benchmark_spec, YCSBConfig)
            return f"ycsb_{config.protocol}_hn{config.coordinator_num}_pn{config.partition_num}_w{config.worker_num}_{config.query_type}_ro{config.benchmark_spec.read_only_ratio}_co{config.benchmark_spec.cross_ratio}_z{config.benchmark_spec.zipf_theta}"
        case _:
            raise RuntimeError(f"unsupported benchmark: {config.benchmark}")


def find_track_dir(config: TraceConfig) -> Path:
    if not config.track_root.exists():
        raise FileNotFoundError(f"track root not found: {config.track_root}")

    pattern = build_track_pattern(config)
    matches = sorted(path for path in config.track_root.glob(pattern) if path.is_dir())

    if not matches:
        raise FileNotFoundError(f"no matching trace directory found for pattern: {pattern}")

    if len(matches) == 1:
        return matches[0]

    names = ", ".join(path.name for path in matches)
    raise RuntimeError(f"multiple trace directories matched: {names}; rerun with --protocol")


def trace_files(track_dir: Path) -> list[Path]:
    return sorted(track_dir.glob("trace_coordinator0_worker0.csv"))


def iter_trace_step(track_dir: Path, step: int) -> Iterator[tuple[np.ndarray, np.ndarray, np.ndarray]]:
    valid_ops = {member.value for member in OpType}

    ops_buf: list[str] = []
    table_ids_buf: list[int] = []
    keys_buf: list[int] = []

    def flush_chunk() -> tuple[np.ndarray, np.ndarray, np.ndarray] | None:
        if not ops_buf:
            return None
        ops = np.array(ops_buf, dtype="<U1")
        table_ids = np.array(table_ids_buf, dtype=np.int64)
        keys = np.array(keys_buf, dtype=np.int64)
        ops_buf.clear()
        table_ids_buf.clear()
        keys_buf.clear()
        return ops, table_ids, keys

    if step <= 0:
        raise ValueError("step must be positive")

    current_txn: str | None = None
    txn_count = 0

    for csv_path in trace_files(track_dir):
        with csv_path.open("r", newline="", buffering=1024 * 1024) as handle:
            print(f"Processing trace file: {csv_path}")
            reader = csv.reader(handle)
            for row in reader:
                if len(row) != 4:
                    continue
                txn_id, op, table_id, key = row
                if op not in valid_ops:
                    continue

                try:
                    table_id_int = int(table_id)
                    key_int = int(key)
                except ValueError:
                    continue

                # detect txn boundary before appending this row
                if txn_id != current_txn:
                    current_txn = txn_id
                    txn_count += 1


                if txn_count >= step:
                    chunk = flush_chunk()
                    if chunk is not None:
                        yield chunk
                    txn_count = 1

                # append this row to buffers (part of current txn)
                ops_buf.append(op)
                table_ids_buf.append(table_id_int)
                keys_buf.append(key_int)

            # end of file: flush remaining data
            chunk = flush_chunk()
            if chunk is not None:
                yield chunk


def collect_stats(track_dir: Path, step: int = 100) -> TraceStats:
    statistics = TraceStats()
    for ops, table_ids, keys in iter_trace_step(track_dir, step):
        statistics.update(ops, table_ids, keys)
    return statistics


def process_stats(stats: TraceStats) -> dict[int, list[float]]:
    table_coverages = {}
    for table_id, table_stats in stats.tables.items():
        coverage = [
            len(coverage_set) / (table_stats.max_key - table_stats.min_key + 1) for coverage_set in table_stats.coverage
        ]
        table_coverages[table_id] = coverage
    return table_coverages

def plot_line_chart(
    title: str,
    x_values: Sequence[int] | Sequence[float] | Sequence[str],
    y_values: Sequence[int] | Sequence[float],
    x_label: str,
    y_label: str,
    output_path: str | os.PathLike,
    x_formatter: ticker.Formatter | None = None,
    y_formatter: ticker.Formatter | None = None,
):
    os.makedirs(output_path, exist_ok=True)

    output_path = Path(output_path) / (title.replace(" ", "-").replace("/", "_").lower() + ".pdf")
    fig, ax = plt.subplots()
    ax.plot(x_values, y_values, label="coverage_rate")
    ax.set_title(title)
    ax.set_xlabel(x_label)
    ax.set_ylabel(y_label)
    ax.set_ylim(0, 1)
    ax.grid(axis="y")
    if x_formatter is not None:
        ax.xaxis.set_major_formatter(x_formatter)
    if y_formatter is not None:
        ax.yaxis.set_major_formatter(y_formatter)
    ax.legend()
    fig.savefig(output_path)
    plt.close(fig)

def main() -> None:
    config = parse_args()
    step = 100
    track_dir = find_track_dir(config)

    statistics = collect_stats(track_dir, step)

    table_coverages = process_stats(statistics)

    for table_id, coverage in table_coverages.items():
        plot_line_chart(
            title=f"{config.protocol} {config.query_type} table access coverage over time table {table_id}",
            x_values=[step * i for i in range(len(coverage))],
            y_values=coverage,
            x_label="Time (binned by transactions)",
            y_label="Key Access Coverage",
            output_path=config.output_file.parent,
            x_formatter=None,
            y_formatter=ticker.PercentFormatter(xmax=1.0),
        )


if __name__ == "__main__":
    main()
