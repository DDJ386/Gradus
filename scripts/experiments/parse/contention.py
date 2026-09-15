"""Parse the Gradus contention sweep."""

import argparse
import csv
import math
from collections import defaultdict
from dataclasses import asdict
from pathlib import Path

from scripts.common import make_ycsb_logfile_name_template
from scripts.experiments.run.contention import EXPERIMENT_LOG_DIR, VARIANTS, configurations
from scripts.parse.parse_ycsb import parse_log_file


NAME_KEYS = (
    "protocol", "host_num", "partition_num", "worker_num", "query_type",
    "read_only_ratio", "read_write_ratio", "cross_ratio", "zipf_theta",
    "gradus_hotset_sample_probability", "gradus_hotset_window_ms",
    "gradus_hotset_heap_capacity", "gradus_hotset_size", "gradus_hotset_sketch_width",
    "gradus_hotset_sketch_depth", "gradus_hotset_sample_decay_shift",
    "gradus_promotion_sample_probability", "gradus_promotion_local_memory_bytes",
    "gradus_promotion_max_slots", "gradus_promotion_local_sketch_width",
    "gradus_promotion_local_sketch_depth", "gradus_promotion_remote_sketch_width",
    "gradus_promotion_remote_sketch_depth", "gradus_promotion_sketch_decay_interval_ms",
    "gradus_promotion_sketch_decay_shift", "gradus_promotion_clock_scan_limit", "num_key",
)


def expected(log_dir: Path, short: bool, ratios: set[int] | None, repeat_count: int):
    for repeat in range(1, repeat_count + 1):
        for args in configurations(short, ratios):
            template = make_ycsb_logfile_name_template(**{key: args[key] for key in NAME_KEYS})
            root = log_dir / f"repeat-{repeat:03d}" / args["variant_slug"]
            for host_id in range(args["host_num"]):
                yield args | {"repeat": repeat}, root / template.substitute(host_id=host_id)


def parse_hosts(items):
    for args, path in items:
        if not path.is_file():
            continue
        try:
            record = parse_log_file(path)
        except ValueError as error:
            print(f"warning: {error}")
            continue
        if record is None:
            continue
        row = asdict(record)
        row.pop("abort_rate", None)
        row.update(workload=args["workload"], variant_slug=args["variant_slug"],
                   variant_label=args["variant_label"], contention_ratio=args["contention_ratio"],
                   repeat=args["repeat"])
        yield row


def aggregate_runs(rows, expected_items):
    groups = defaultdict(list)
    for row in rows:
        groups[(row["repeat"], row["contention_ratio"], row["variant_slug"])].append(row)
    output = []
    for args, _path in expected_items:
        key = (args["repeat"], args["contention_ratio"], args["variant_slug"])
        if any(row["repeat"] == key[0] and row["contention_ratio"] == key[1] and row["variant_slug"] == key[2] for row in output):
            continue
        group = groups[key]
        throughputs = [float(row["throughput"]) for row in group]
        row = {"workload": args["workload"], "repeat": key[0], "contention_ratio": key[1],
               "variant_slug": key[2], "variant_label": args["variant_label"],
               "observed_host_count": len(group), "expected_host_count": args["host_num"],
               "complete": len(group) == args["host_num"]}
        if throughputs:
            mean = sum(throughputs) / len(throughputs)
            row.update(throughput=sum(throughputs), throughput_host_mean=mean,
                       throughput_host_stddev=math.sqrt(sum((x - mean) ** 2 for x in throughputs) / len(throughputs)))
        message_waits = [float(host["message_wait"]) for host in group if host.get("message_wait") is not None]
        if message_waits:
            row["message_wait"] = sum(message_waits) / len(message_waits)
        accesses = sum(int(host["access"]) for host in group if host.get("access") is not None)
        accesses_with_req = sum(int(host["access_with_req"]) for host in group
                                if host.get("access_with_req") is not None)
        if accesses:
            row["access_with_req_rate"] = accesses_with_req / accesses
        final_sizes = [int(host["final_hotset_size"]) for host in group if host.get("final_hotset_size") is not None]
        final_capacities = [int(host["final_hotset_capacity"]) for host in group
                            if host.get("final_hotset_capacity") is not None]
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
        groups[(row["contention_ratio"], row["variant_slug"])].append(row)
    output = []
    for key in sorted(groups):
        complete = [row for row in groups[key] if row["complete"]]
        first = groups[key][0]
        row = {"workload": first["workload"], "contention_ratio": key[0],
               "variant_slug": key[1], "variant_label": first["variant_label"],
               "observed_repeat_count": len(complete), "expected_repeat_count": repeat_count,
               "complete": len(complete) == repeat_count}
        for metric in ("throughput", "message_wait", "final_hotset_size", "final_hotset_capacity",
                       "hotset_occupancy", "access_with_req_rate"):
            values = [float(item[metric]) for item in complete if metric in item]
            if values:
                row[metric] = sum(values) / len(values)
                row[f"{metric}_repeat_stddev"] = math.sqrt(
                    sum((value - row[metric]) ** 2 for value in values) / len(values))
        output.append(row)
    return output


def write_csv(rows, path):
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = sorted({key for row in rows for key in row})
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, extrasaction="ignore")
        writer.writeheader(); writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--log-dir", type=Path, default=Path(EXPERIMENT_LOG_DIR))
    parser.add_argument("--output-dir", type=Path, default=Path("results/parsed/contention"))
    parser.add_argument("--repeat-count", type=int, default=1)
    parser.add_argument("--short", action="store_true")
    parser.add_argument("--cross-ratio", action="append", type=int)
    args = parser.parse_args()
    ratios = set(args.cross_ratio) if args.cross_ratio else None
    if args.repeat_count < 1:
        parser.error("--repeat-count must be positive")
    items = list(expected(args.log_dir, args.short, ratios, args.repeat_count))
    hosts = list(parse_hosts(items)); runs = aggregate_runs(hosts, items)
    aggregates = aggregate_repeats(runs, args.repeat_count)
    write_csv(hosts, args.output_dir / "contention_hosts.csv")
    write_csv(runs, args.output_dir / "contention_runs.csv")
    write_csv(aggregates, args.output_dir / "contention.csv")
    print(f"parsed {len(hosts)} host records and {len(runs)} configurations")


if __name__ == "__main__":
    main()
