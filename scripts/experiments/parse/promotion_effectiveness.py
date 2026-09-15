"""Parse Gradus promotion-effectiveness logs."""

import argparse
import csv
import math
from collections import defaultdict
from dataclasses import asdict
from pathlib import Path

from scripts.common import make_ycsb_logfile_name_template
from scripts.experiments.run.promotion_effectiveness import EXPERIMENT_LOG_DIR, ZIPF_THETAS, configurations
from scripts.parse.parse_ycsb import parse_log_file

NAME_KEYS = (
    "protocol", "host_num", "partition_num", "worker_num", "query_type", "read_only_ratio",
    "read_write_ratio", "cross_ratio", "zipf_theta", "gradus_hotset_sample_probability",
    "gradus_hotset_window_ms", "gradus_hotset_heap_capacity", "gradus_hotset_size",
    "gradus_hotset_sketch_width", "gradus_hotset_sketch_depth", "gradus_hotset_sample_decay_shift",
    "gradus_promotion_sample_probability", "gradus_promotion_local_memory_bytes",
    "gradus_promotion_max_slots", "gradus_promotion_local_sketch_width",
    "gradus_promotion_local_sketch_depth", "gradus_promotion_remote_sketch_width",
    "gradus_promotion_remote_sketch_depth", "gradus_promotion_sketch_decay_interval_ms",
    "gradus_promotion_sketch_decay_shift", "gradus_promotion_clock_scan_limit", "num_key",
)
SUM_FIELDS = ("promotion_count", "promoted_bytes", "demotion_count", "demoted_bytes",
              "local_value_accesses", "cxl_value_accesses")


def expected(log_dir, repeat_count, short, zipf_thetas):
    for repeat in range(1, repeat_count + 1):
        for args in configurations(short, zipf_thetas):
            template = make_ycsb_logfile_name_template(**{key: args[key] for key in NAME_KEYS})
            root = log_dir / f"repeat-{repeat:03d}" / args["variant_slug"]
            for host_id in range(args["host_num"]):
                yield args | {"repeat": repeat}, root / template.substitute(host_id=host_id)


def host_records(items):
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
                   variant_label=args["variant_label"], repeat=args["repeat"],
                   locality_parameter=args["locality_parameter"])
        yield row


def population_stddev(values):
    mean = sum(values) / len(values)
    return math.sqrt(sum((value - mean) ** 2 for value in values) / len(values))


def aggregate_runs(rows, expected_items):
    groups = defaultdict(list)
    for row in rows:
        groups[(row["repeat"], row["locality_parameter"], row["variant_slug"])].append(row)
    expected_groups = {}
    for args, _path in expected_items:
        expected_groups[(args["repeat"], args["locality_parameter"], args["variant_slug"])] = args
    output = []
    for key in sorted(expected_groups):
        args = expected_groups[key]
        group = groups.get(key, [])
        throughput = [float(row["throughput"]) for row in group]
        row = {"workload": args["workload"], "repeat": key[0], "locality_parameter": key[1],
               "variant_slug": key[2], "variant_label": args["variant_label"],
               "observed_host_count": len(group), "expected_host_count": args["host_num"],
               "complete": len(group) == args["host_num"]}
        if throughput:
            row["throughput"] = sum(throughput)
            row["throughput_host_stddev"] = population_stddev(throughput)
        for field in SUM_FIELDS:
            row[field] = sum(int(host[field]) for host in group if host.get(field) is not None)
        accesses = row["local_value_accesses"] + row["cxl_value_accesses"]
        row["local_dram_hit_ratio"] = row["local_value_accesses"] / accesses if accesses else 0.0
        output.append(row)
    return output


def aggregate_repeats(rows, repeat_count):
    groups = defaultdict(list)
    for row in rows:
        groups[(row["locality_parameter"], row["variant_slug"])].append(row)
    output = []
    for key in sorted(groups):
        complete = [row for row in groups[key] if row["complete"]]
        first = groups[key][0]
        row = {"workload": first["workload"], "locality_parameter": key[0],
               "variant_slug": key[1], "variant_label": first["variant_label"],
               "observed_repeat_count": len(complete), "expected_repeat_count": repeat_count,
               "complete": len(complete) == repeat_count}
        for field in ("throughput", *SUM_FIELDS, "local_dram_hit_ratio"):
            values = [float(item[field]) for item in complete if field in item]
            if values:
                row[field] = sum(values) / len(values)
                row[f"{field}_repeat_stddev"] = population_stddev(values)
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
    parser.add_argument("--output-dir", type=Path, default=Path("results/parsed/promotion_effectiveness"))
    parser.add_argument("--repeat-count", type=int, default=1)
    parser.add_argument("--short", action="store_true")
    parser.add_argument("--zipf", action="append", type=float, choices=ZIPF_THETAS)
    args = parser.parse_args()
    if args.repeat_count < 1:
        parser.error("--repeat-count must be positive")
    selected = set(args.zipf) if args.zipf else None
    expected_items = list(expected(args.log_dir, args.repeat_count, args.short, selected))
    hosts = list(host_records(expected_items))
    runs = aggregate_runs(hosts, expected_items)
    aggregates = aggregate_repeats(runs, args.repeat_count)
    write_csv(hosts, args.output_dir / "promotion_effectiveness_hosts.csv")
    write_csv(runs, args.output_dir / "promotion_effectiveness_runs.csv")
    write_csv(aggregates, args.output_dir / "promotion_effectiveness.csv")
    print(f"parsed {len(hosts)} host records and {len(runs)} runs")


if __name__ == "__main__":
    main()
