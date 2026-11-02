"""Parse workload-characteristics sensitivity logs."""

import argparse
import csv
import math
from collections import defaultdict
from dataclasses import asdict
from pathlib import Path

from scripts.common import make_tpcc_logfile_name_template, make_ycsb_logfile_name_template
from scripts.experiments.run.workload_sensitivity import (
    EXPERIMENT_LOG_DIR,
    WORKLOADS,
    YCSB_ZIPF_THETAS,
    PROTOCOLS,
    configurations,
    parse_tpcc_ratio,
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
            characteristic=args["characteristic"],
            repeat=repeat,
        )
        yield row


def population_stddev(values: list[float]) -> float:
    mean = sum(values) / len(values)
    return math.sqrt(sum((value - mean) ** 2 for value in values) / len(values))


def aggregate_runs(rows: list[dict], expected) -> list[dict]:
    groups = defaultdict(list)
    for row in rows:
        key = (row["benchmark"], row["protocol_label"], str(row["characteristic"]), row["repeat"])
        groups[key].append(row)

    expected_groups = {}
    for benchmark, args, repeat, _path in expected:
        key = (benchmark, args["protocol_label"], str(args["characteristic"]), repeat)
        expected_groups[key] = args

    output = []
    for key, args in expected_groups.items():
        benchmark, protocol_label, characteristic, repeat = key
        group = groups.get(key, [])
        throughputs = [float(row["throughput"]) for row in group]
        row = {
            "benchmark": benchmark,
            "workload": args["workload"],
            "protocol_label": protocol_label,
            "characteristic": characteristic,
            "repeat": repeat,
            "observed_host_count": len(group),
            "expected_host_count": args["host_num"],
            "complete": len(group) == args["host_num"],
        }
        if benchmark == "ycsb":
            row["zipf_theta"] = args["zipf_theta"]
        else:
            row["neworder_remote_ratio"] = args["neworder_remote_ratio"]
            row["payment_remote_ratio"] = args["payment_remote_ratio"]
        if throughputs:
            row["throughput"] = sum(throughputs)
            row["throughput_host_stddev"] = population_stddev(throughputs)
        output.append(row)
    return output


def aggregate_repeats(rows: list[dict], repeat_count: int) -> list[dict]:
    groups = defaultdict(list)
    for row in rows:
        key = (row["benchmark"], row["protocol_label"], row["characteristic"])
        groups[key].append(row)

    output = []
    for key, group in groups.items():
        benchmark, protocol_label, characteristic = key
        complete_runs = [row for row in group if row["complete"]]
        row = {
            "benchmark": benchmark,
            "workload": benchmark,
            "protocol_label": protocol_label,
            "characteristic": characteristic,
            "observed_repeat_count": len(complete_runs),
            "expected_repeat_count": repeat_count,
            "complete": len(complete_runs) == repeat_count,
        }
        for field in ("zipf_theta", "neworder_remote_ratio", "payment_remote_ratio"):
            if field in group[0]:
                row[field] = group[0][field]
        throughputs = [float(item["throughput"]) for item in complete_runs if "throughput" in item]
        if throughputs:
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
    parser.add_argument("--output-dir", type=Path, default=Path("results/parsed/workload_sensitivity"))
    parser.add_argument("--repeat-count", type=int, default=1)
    parser.add_argument("--short", action="store_true")
    parser.add_argument("--workload", action="append", choices=WORKLOADS)
    parser.add_argument("--protocol", action="append", choices=tuple(value.label for value in PROTOCOLS))
    parser.add_argument("--zipf", action="append", type=float, choices=YCSB_ZIPF_THETAS)
    parser.add_argument("--tpcc-ratio", action="append", type=parse_tpcc_ratio, metavar="NEWORDER,PAYMENT")
    args = parser.parse_args()
    if args.repeat_count < 1:
        parser.error("--repeat-count must be positive")
    filters = {
        "short": args.short,
        "workloads": set(args.workload) if args.workload else None,
        "protocols": set(args.protocol) if args.protocol else None,
        "zipf_thetas": set(args.zipf) if args.zipf else None,
        "tpcc_ratios": set(args.tpcc_ratio) if args.tpcc_ratio else None,
    }
    expected = list(expected_records(args.log_dir, args.repeat_count, **filters))
    hosts = list(host_records(expected))
    runs = aggregate_runs(hosts, expected)
    aggregates = aggregate_repeats(runs, args.repeat_count)
    write_csv(hosts, args.output_dir / "workload_sensitivity_hosts.csv")
    write_csv(runs, args.output_dir / "workload_sensitivity_runs.csv")
    write_csv(aggregates, args.output_dir / "workload_sensitivity.csv")
    print(f"parsed {len(hosts)} host records and {len(runs)} configurations")


if __name__ == "__main__":
    main()
