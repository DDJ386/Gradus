"""Parse Tigon working-set experiment logs."""

import argparse
import csv
import math
from collections import defaultdict
from dataclasses import asdict
from pathlib import Path

from scripts.common import make_tpcc_logfile_name_template, make_ycsb_logfile_name_template
from scripts.experiments.run.pasha_working_set import HWCC_CAPACITY_MIB, PROTOCOLS, YCSB_WORKLOADS, configurations
from scripts.parse.parse_tpcc import parse_log_file as parse_tpcc_log
from scripts.parse.parse_ycsb import parse_log_file as parse_ycsb_log


def expected_paths(log_dir, *, short, workloads, repeat_count):
    for benchmark, args in configurations(short=short, workloads=workloads):
        keys = ["protocol", "host_num", "partition_num", "worker_num", "query_type",
                "gradus_hotset_sample_probability", "gradus_hotset_window_ms", "gradus_hotset_heap_capacity",
                "gradus_hotset_size", "gradus_hotset_sketch_width", "gradus_hotset_sketch_depth",
                "gradus_hotset_sample_decay_shift"]
        if benchmark == "tpcc":
            keys += ["neworder_remote_ratio", "payment_remote_ratio"]
            template = make_tpcc_logfile_name_template(**{key: args[key] for key in keys})
        else:
            keys += ["read_only_ratio", "read_write_ratio", "cross_ratio", "zipf_theta", "num_key"]
            template = make_ycsb_logfile_name_template(**{key: args[key] for key in keys})
        for repeat in range(1, repeat_count + 1):
            root = Path(log_dir) / f"hwcc_{HWCC_CAPACITY_MIB}mib"
            if repeat_count > 1:
                root /= f"repeat-{repeat:03d}"
            for host_id in range(args["host_num"]):
                yield args | {"repeat": repeat}, root / template.substitute(host_id=host_id)


def records(paths):
    for args, path in paths:
        if not path.is_file():
            continue
        for parser, benchmark in ((parse_tpcc_log, "tpcc"), (parse_ycsb_log, "ycsb")):
            try:
                record = parser(path)
            except ValueError:
                continue
            if record is None:
                continue
            row = asdict(record); row.pop("abort_rate", None)
            if benchmark == "tpcc":
                row.update(benchmark="tpcc", workload="tpcc", working_set_size=record.partition_num)
            else:
                workload = {100: "ycsb_r100", 95: "ycsb_r95", 50: "ycsb_r50_w50", 0: "ycsb_w100"}.get(record.read_write_ratio)
                row.update(benchmark="ycsb", workload=workload, working_set_size=record.num_key)
            row.update(protocol_label=args["protocol_label"], repeat=args["repeat"])
            yield row
            break


def write_csv(rows, path):
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = sorted({key for row in rows for key in row})
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields); writer.writeheader(); writer.writerows(rows)


def aggregate(rows, *, short, workloads, repeat_count):
    groups = defaultdict(list)
    for row in rows:
        groups[(row["repeat"], row["benchmark"], row["workload"], row["protocol_label"], row["working_set_size"])].append(row)
    expected = {(repeat, benchmark, args["workload"], args["protocol_label"], args["working_set_size"]): True
                for repeat in range(1, repeat_count + 1) for benchmark, args in configurations(short=short, workloads=workloads)}
    output = []
    for key in sorted(expected):
        repeat, benchmark, workload, protocol, size = key
        group = groups.get(key, [])
        row = {"benchmark": benchmark, "workload": workload, "protocol_label": protocol,
               "working_set_size": size, "repeat": repeat, "observed_host_count": len(group),
               "expected_host_count": 8, "complete": len(group) == 8}
        values = [float(item["throughput"]) for item in group if item.get("throughput") is not None]
        if values:
            mean = sum(values) / len(values)
            row.update(throughput=sum(values), throughput_host_stddev=math.sqrt(sum((x - mean) ** 2 for x in values) / len(values)))
        output.append(row)
    return output


def aggregate_repeats(rows, repeat_count):
    groups = defaultdict(list)
    for row in rows:
        groups[(row["benchmark"], row["workload"], row["protocol_label"], row["working_set_size"])].append(row)
    output = []
    for key, group in sorted(groups.items()):
        complete = [row for row in group if row["complete"]]
        row = dict(zip(("benchmark", "workload", "protocol_label", "working_set_size"), key))
        row.update(observed_repeat_count=len(complete), expected_repeat_count=repeat_count, complete=len(complete) == repeat_count)
        values = [float(item["throughput"]) for item in complete if "throughput" in item]
        if values:
            mean = sum(values) / len(values)
            row.update(throughput=mean, throughput_repeat_stddev=math.sqrt(sum((x - mean) ** 2 for x in values) / len(values)))
        output.append(row)
    return output


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--log-dir", type=Path, default=Path("results/logs/pasha_working_set"))
    parser.add_argument("--output-dir", type=Path, default=Path("results/parsed/pasha_working_set"))
    parser.add_argument("--short", action="store_true")
    parser.add_argument("--repeat-count", type=int, default=1)
    parser.add_argument("--workload", action="append", choices=("tpcc", *(name for name, _ in YCSB_WORKLOADS)))
    args = parser.parse_args(); selected = set(args.workload) if args.workload else None
    if args.repeat_count < 1:
        parser.error("--repeat-count must be positive")
    paths = expected_paths(args.log_dir, short=args.short, workloads=selected, repeat_count=args.repeat_count)
    rows = list(records(paths)); write_csv(rows, args.output_dir / "pasha_working_set_hosts.csv")
    runs = aggregate(rows, short=args.short, workloads=selected, repeat_count=args.repeat_count)
    write_csv(runs, args.output_dir / "pasha_working_set_runs.csv")
    write_csv(aggregate_repeats(runs, args.repeat_count), args.output_dir / "pasha_working_set.csv")
    print(f"parsed {len(rows)} host records into {args.output_dir}")


if __name__ == "__main__":
    main()
