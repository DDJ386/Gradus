"""Parse the Gradus contention sweep."""

import argparse
import csv
import math
from collections import defaultdict
from dataclasses import asdict
from pathlib import Path

from scripts.common import make_tpcc_logfile_name_template, make_ycsb_logfile_name_template
from scripts.experiments.run.contention import EXPERIMENT_LOG_DIR, WORKLOADS, configurations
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


def expected(log_dir, short, ratios, repeat_count, workloads=None):
    for repeat in range(1, repeat_count + 1):
        for benchmark, args in configurations(short, ratios, workloads):
            if benchmark == "tpcc":
                keys = (*COMMON_NAME_KEYS, "neworder_remote_ratio", "payment_remote_ratio")
                template = make_tpcc_logfile_name_template(**{key: args[key] for key in keys})
            else:
                keys = (
                    *COMMON_NAME_KEYS, "read_only_ratio", "read_write_ratio", "cross_ratio",
                    "zipf_theta", "num_key",
                )
                template = make_ycsb_logfile_name_template(**{key: args[key] for key in keys})
            root = log_dir / f"repeat-{repeat:03d}" / args["variant_slug"]
            for host_id in range(args["host_num"]):
                yield benchmark, args | {"repeat": repeat}, root / template.substitute(host_id=host_id)


def parse_hosts(items):
    for benchmark, args, path in items:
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
            benchmark=benchmark, workload=args["workload"], variant_slug=args["variant_slug"],
            variant_label=args["variant_label"], contention_ratio=args["contention_ratio"],
            repeat=args["repeat"],
        )
        yield row


def population_stddev(values):
    mean = sum(values) / len(values)
    return math.sqrt(sum((value - mean) ** 2 for value in values) / len(values))


def aggregate_runs(rows, expected_items):
    groups = defaultdict(list)
    for row in rows:
        key = (
            row["benchmark"], row["workload"], row["repeat"],
            row["contention_ratio"], row["variant_slug"],
        )
        groups[key].append(row)

    expected_groups = {}
    for benchmark, args, _path in expected_items:
        key = (
            benchmark, args["workload"], args["repeat"],
            args["contention_ratio"], args["variant_slug"],
        )
        expected_groups[key] = args

    output = []
    for key in sorted(expected_groups):
        benchmark, workload, repeat, ratio, variant_slug = key
        args = expected_groups[key]
        group = groups.get(key, [])
        row = {
            "benchmark": benchmark, "workload": workload, "repeat": repeat,
            "contention_ratio": ratio, "variant_slug": variant_slug,
            "variant_label": args["variant_label"], "observed_host_count": len(group),
            "expected_host_count": args["host_num"], "complete": len(group) == args["host_num"],
        }
        throughputs = [float(host["throughput"]) for host in group]
        if throughputs:
            row.update(
                throughput=sum(throughputs), throughput_host_mean=sum(throughputs) / len(throughputs),
                throughput_host_stddev=population_stddev(throughputs),
            )
        message_waits = [float(host["message_wait"]) for host in group if host.get("message_wait") is not None]
        if message_waits:
            row["message_wait"] = sum(message_waits) / len(message_waits)
        accesses = sum(int(host["access"]) for host in group if host.get("access") is not None)
        accesses_with_req = sum(
            int(host["access_with_req"]) for host in group if host.get("access_with_req") is not None
        )
        if accesses:
            row["access_with_req_rate"] = accesses_with_req / accesses
        final_sizes = [int(host["final_hotset_size"]) for host in group if host.get("final_hotset_size") is not None]
        final_capacities = [
            int(host["final_hotset_capacity"]) for host in group
            if host.get("final_hotset_capacity") is not None
        ]
        if final_sizes:
            row["final_hotset_size"] = sum(final_sizes) / len(final_sizes)
        if final_capacities:
            row["final_hotset_capacity"] = sum(final_capacities) / len(final_capacities)
            row["hotset_occupancy"] = row.get("final_hotset_size", 0) / row["final_hotset_capacity"]
        output.append(row)
    return output


def aggregate_repeats(rows, repeat_count):
    groups = defaultdict(list)
    for row in rows:
        key = (row["benchmark"], row["workload"], row["contention_ratio"], row["variant_slug"])
        groups[key].append(row)
    output = []
    for key in sorted(groups):
        benchmark, workload, ratio, variant_slug = key
        group = groups[key]
        complete = [row for row in group if row["complete"]]
        row = {
            "benchmark": benchmark, "workload": workload, "contention_ratio": ratio,
            "variant_slug": variant_slug, "variant_label": group[0]["variant_label"],
            "observed_repeat_count": len(complete), "expected_repeat_count": repeat_count,
            "complete": len(complete) == repeat_count,
        }
        for metric in (
            "throughput", "message_wait", "final_hotset_size", "final_hotset_capacity",
            "hotset_occupancy", "access_with_req_rate",
        ):
            values = [float(item[metric]) for item in complete if metric in item]
            if values:
                row[metric] = sum(values) / len(values)
                row[f"{metric}_repeat_stddev"] = population_stddev(values)
        output.append(row)
    return output


def write_csv(rows, path):
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = sorted({key for row in rows for key in row})
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--log-dir", type=Path, default=Path(EXPERIMENT_LOG_DIR))
    parser.add_argument("--output-dir", type=Path, default=Path("results/parsed/contention"))
    parser.add_argument("--repeat-count", type=int, default=1)
    parser.add_argument("--short", action="store_true")
    parser.add_argument("--cross-ratio", action="append", type=int)
    parser.add_argument(
        "--workload", action="append", choices=WORKLOADS,
        help="parse only this workload; repeat the option to select multiple",
    )
    args = parser.parse_args()
    ratios = set(args.cross_ratio) if args.cross_ratio else None
    workloads = set(args.workload) if args.workload else None
    if args.repeat_count < 1:
        parser.error("--repeat-count must be positive")
    items = list(expected(args.log_dir, args.short, ratios, args.repeat_count, workloads))
    hosts = list(parse_hosts(items))
    runs = aggregate_runs(hosts, items)
    aggregates = aggregate_repeats(runs, args.repeat_count)
    write_csv(hosts, args.output_dir / "contention_hosts.csv")
    write_csv(runs, args.output_dir / "contention_runs.csv")
    write_csv(aggregates, args.output_dir / "contention.csv")
    print(f"parsed {len(hosts)} host records and {len(runs)} configurations")


if __name__ == "__main__":
    main()
