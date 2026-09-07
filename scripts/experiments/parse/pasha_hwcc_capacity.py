"""Parse Pasha HWcc-capacity experiment logs."""

import argparse
import csv
import math
from collections import defaultdict
from dataclasses import asdict
from pathlib import Path

from scripts.common import make_tpcc_logfile_name_template, make_ycsb_logfile_name_template
from scripts.experiments.run.pasha_hwcc_capacity import CAPACITY_MIB, EXPERIMENT_LOG_DIR, configurations
from scripts.parse.parse_tpcc import parse_log_file as parse_tpcc_log
from scripts.parse.parse_ycsb import parse_log_file as parse_ycsb_log


def expected_paths(log_dir: Path, *, short: bool, workloads: set[str] | None):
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
        for host_id in range(args["host_num"]):
            yield args, Path(args["log_dir"]) / template.substitute(host_id=host_id)


def records(paths):
    for args, path in paths:
        if not path.is_file():
            continue
        record = None
        try:
            record = parse_tpcc_log(path)
        except ValueError:
            pass
        if record is not None:
            row = asdict(record); row.update(benchmark="tpcc", workload="tpcc"); row.update(
                protocol_label=args["protocol_label"], hwcc_capacity_mib=args["hwcc_capacity_mib"])
            yield row; continue
        try:
            record = parse_ycsb_log(path)
        except ValueError:
            pass
        if record is not None:
            workload = "ycsb_z07" if record.zipf_theta == 0.7 else "ycsb_z099"
            row = asdict(record); row.update(benchmark="ycsb", workload=workload); row.update(
                protocol_label=args["protocol_label"], hwcc_capacity_mib=args["hwcc_capacity_mib"])
            yield row


def write_csv(rows, path: Path):
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = sorted({key for row in rows for key in row})
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields); writer.writeheader(); writer.writerows(rows)


def aggregate(rows, *, short=False, workloads=None):
    groups = defaultdict(list)
    for row in rows:
        groups[(row["benchmark"], row["workload"], row["protocol_label"], row["hwcc_capacity_mib"])].append(row)
    expected = {(b, a["workload"], a["protocol_label"], a["hwcc_capacity_mib"]): a
                for b, a in configurations(short=short, workloads=workloads)}
    output = []
    for benchmark, workload, protocol, capacity in sorted(expected):
        group = groups.get((benchmark, workload, protocol, capacity), [])
        row = {"benchmark": benchmark, "workload": workload, "protocol_label": protocol,
               "hwcc_capacity_mib": capacity, "hwcc_capacity_bytes": capacity * 1024 * 1024,
               "observed_host_count": len(group), "expected_host_count": 8, "complete": len(group) == 8}
        throughput = [float(x["throughput"]) for x in group if x.get("throughput") is not None]
        abort = [float(x["abort_rate"]) for x in group if x.get("abort_rate") is not None]
        if throughput:
            row["throughput"] = sum(throughput); row["throughput_host_stddev"] = math.sqrt(sum((x - sum(throughput) / len(throughput)) ** 2 for x in throughput) / len(throughput))
        if abort:
            row["abort_rate"] = sum(abort) / len(abort); row["abort_rate_host_stddev"] = math.sqrt(sum((x - row["abort_rate"]) ** 2 for x in abort) / len(abort))
        output.append(row)
    return output


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--log-dir", type=Path, default=Path(EXPERIMENT_LOG_DIR))
    parser.add_argument("--output-dir", type=Path, default=Path("results/parsed/pasha_hwcc_capacity"))
    parser.add_argument("--short", action="store_true")
    parser.add_argument("--workload", action="append", choices=("tpcc", "ycsb_z07", "ycsb_z099"))
    args = parser.parse_args(); selected = set(args.workload) if args.workload else None
    paths = ((a, Path(str(p).replace(EXPERIMENT_LOG_DIR, str(args.log_dir), 1)))
             for a, p in expected_paths(Path(args.log_dir), short=args.short, workloads=selected))
    rows = list(records(paths))
    write_csv(rows, args.output_dir / "pasha_hwcc_capacity_hosts.csv")
    write_csv(aggregate(rows, short=args.short, workloads=selected), args.output_dir / "pasha_hwcc_capacity.csv")
    print(f"parsed {len(rows)} host records into {args.output_dir}")


if __name__ == "__main__":
    main()
