"""Parse system-scalability logs into host, run, and repeated-run CSV files."""

import argparse
import csv
import math
from collections import defaultdict
from dataclasses import asdict
from pathlib import Path

from scripts.common import make_tpcc_logfile_name_template, make_ycsb_logfile_name_template
from scripts.experiments.run.system_scalability import (
    EXPERIMENT_LOG_DIR,
    HOST_COUNTS,
    PROTOCOLS,
    WORKLOADS,
    configurations,
)
from scripts.parse.parse_tpcc import parse_log_file as parse_tpcc_log
from scripts.parse.parse_ycsb import parse_log_file as parse_ycsb_log


COMMON_NAME_KEYS = (
    "protocol", "host_num", "partition_num", "worker_num", "query_type",
    "gradus_hotset_sample_probability", "gradus_hotset_window_ms",
    "gradus_hotset_heap_capacity", "gradus_hotset_size", "gradus_hotset_sketch_width",
    "gradus_hotset_sketch_depth", "gradus_hotset_sample_decay_shift",
    "gradus_promotion_sample_probability", "gradus_promotion_local_memory_bytes",
    "gradus_promotion_max_slots", "gradus_promotion_local_sketch_width",
    "gradus_promotion_local_sketch_depth", "gradus_promotion_remote_sketch_width",
    "gradus_promotion_remote_sketch_depth", "gradus_promotion_sketch_decay_interval_ms",
    "gradus_promotion_sketch_decay_shift", "gradus_promotion_clock_scan_limit",
)


def expected_records(log_dir: Path, repeat_count: int, **configuration_filters):
    for repeat in range(1, repeat_count + 1):
        for benchmark, args in configurations(**configuration_filters):
            if benchmark == "tpcc":
                keys = (*COMMON_NAME_KEYS, "neworder_remote_ratio", "payment_remote_ratio")
                template = make_tpcc_logfile_name_template(**{key: args[key] for key in keys})
            else:
                keys = (
                    *COMMON_NAME_KEYS, "read_only_ratio", "read_write_ratio", "cross_ratio",
                    "zipf_theta", "num_key",
                )
                template = make_ycsb_logfile_name_template(**{key: args[key] for key in keys})
            root = log_dir / f"repeat-{repeat:03d}"
            for host_id in range(args["host_num"]):
                yield benchmark, args, repeat, root / template.substitute(host_id=host_id)


def host_records(expected):
    for benchmark, args, repeat, path in expected:
        if not path.is_file():
            continue
        parser = parse_tpcc_log if benchmark == "tpcc" else parse_ycsb_log
        try:
            record = parser(path)
        except ValueError as error:
            print(f"warning: {error}")
            continue
        if record is None:
            print(f"warning: unrecognized log filename: {path}")
            continue
        row = asdict(record)
        row.pop("abort_rate", None)
        row.update(
            benchmark=benchmark,
            workload=args["workload"],
            protocol_label=args["protocol_label"],
            repeat=repeat,
        )
        yield row


def population_stddev(values: list[float]) -> float:
    mean = sum(values) / len(values)
    return math.sqrt(sum((value - mean) ** 2 for value in values) / len(values))


def aggregate_runs(rows: list[dict], expected) -> list[dict]:
    groups = defaultdict(list)
    for row in rows:
        key = (row["workload"], row["protocol_label"], row["host_num"], row["repeat"])
        groups[key].append(row)

    expected_groups = {}
    for benchmark, args, repeat, _path in expected:
        key = (args["workload"], args["protocol_label"], args["host_num"], repeat)
        expected_groups[key] = (benchmark, args)

    output = []
    for key, (benchmark, args) in expected_groups.items():
        workload, protocol_label, host_count, repeat = key
        group = groups.get(key, [])
        throughputs = [float(row["throughput"]) for row in group]
        row = {
            "benchmark": benchmark,
            "workload": workload,
            "protocol_label": protocol_label,
            "host_count": host_count,
            "worker_count": host_count * args["worker_num"],
            "partition_count": args["partition_num"],
            "repeat": repeat,
            "observed_host_count": len(group),
            "expected_host_count": host_count,
            "complete": len(group) == host_count,
        }
        if throughputs:
            row["throughput"] = sum(throughputs)
            row["throughput_host_mean"] = sum(throughputs) / len(throughputs)
            row["throughput_host_stddev"] = population_stddev(throughputs)
        output.append(row)
    return output


def aggregate_repeats(rows: list[dict], repeat_count: int) -> list[dict]:
    groups = defaultdict(list)
    for row in rows:
        groups[(row["workload"], row["protocol_label"], row["host_count"])].append(row)

    output = []
    for (workload, protocol_label, host_count), group in groups.items():
        complete_runs = [row for row in group if row["complete"] and "throughput" in row]
        row = {
            "workload": workload,
            "protocol_label": protocol_label,
            "host_count": host_count,
            "worker_count": group[0]["worker_count"],
            "partition_count": group[0]["partition_count"],
            "observed_repeat_count": len(complete_runs),
            "expected_repeat_count": repeat_count,
            "complete": len(complete_runs) == repeat_count,
        }
        if complete_runs:
            throughputs = [float(item["throughput"]) for item in complete_runs]
            row["throughput"] = sum(throughputs) / len(throughputs)
            row["throughput_repeat_stddev"] = population_stddev(throughputs)
        output.append(row)
    return output


def write_csv(rows: list[dict], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = sorted({key for row in rows for key in row})
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--log-dir", type=Path, default=Path(EXPERIMENT_LOG_DIR))
    parser.add_argument("--output-dir", type=Path, default=Path("results/parsed/system_scalability"))
    parser.add_argument("--repeat-count", type=int, default=1)
    parser.add_argument("--short", action="store_true")
    parser.add_argument("--host-count", action="append", type=int, choices=HOST_COUNTS)
    parser.add_argument("--workload", action="append", choices=WORKLOADS)
    parser.add_argument("--protocol", action="append", choices=tuple(value.label for value in PROTOCOLS))
    args = parser.parse_args()
    if args.repeat_count < 1:
        parser.error("--repeat-count must be positive")
    filters = {
        "short": args.short,
        "host_counts": set(args.host_count) if args.host_count else None,
        "workloads": set(args.workload) if args.workload else None,
        "protocols": set(args.protocol) if args.protocol else None,
    }
    expected = list(expected_records(args.log_dir, args.repeat_count, **filters))
    hosts = list(host_records(expected))
    runs = aggregate_runs(hosts, expected)
    aggregates = aggregate_repeats(runs, args.repeat_count)
    write_csv(hosts, args.output_dir / "system_scalability_hosts.csv")
    write_csv(runs, args.output_dir / "system_scalability_runs.csv")
    write_csv(aggregates, args.output_dir / "system_scalability.csv")
    complete = sum(row["complete"] for row in aggregates)
    print(f"parsed {len(hosts)} host records; {complete}/{len(aggregates)} aggregate points complete")


if __name__ == "__main__":
    main()
