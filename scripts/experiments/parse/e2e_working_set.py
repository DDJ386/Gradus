"""Parse working-set logs into host and configuration CSV files."""

import argparse
import csv
import math
from collections import defaultdict
from dataclasses import asdict
from pathlib import Path

from scripts.experiments.run.e2e_working_set import EXPERIMENT_LOG_DIR, PROTOCOLS, TPCC_PARTITIONS, YCSB_KEYS, YCSB_WORKLOADS, WORKING_SET_CAPACITY, configurations
from scripts.parse.parse_tpcc import parse_log_file as parse_tpcc_log
from scripts.parse.parse_ycsb import parse_log_file as parse_ycsb_log
from scripts.common import make_tpcc_logfile_name_template, make_ycsb_logfile_name_template

LABELS = {protocol: label for label, protocol in PROTOCOLS}


def expected_paths(log_dir, *, short, workloads):
    for benchmark, args in configurations(short=short, workloads=workloads):
        keys = ["protocol", "host_num", "partition_num", "worker_num", "query_type",
                "gradus_hotset_sample_probability", "gradus_hotset_window_ms", "gradus_hotset_heap_capacity",
                "gradus_hotset_size", "gradus_hotset_sketch_width", "gradus_hotset_sketch_depth",
                "gradus_hotset_sample_decay_shift", "gradus_promotion_sample_probability",
                "gradus_promotion_local_memory_bytes", "gradus_promotion_max_slots", "gradus_promotion_local_sketch_width",
                "gradus_promotion_local_sketch_depth", "gradus_promotion_remote_sketch_width",
                "gradus_promotion_remote_sketch_depth", "gradus_promotion_sketch_decay_interval_ms",
                "gradus_promotion_sketch_decay_shift", "gradus_promotion_clock_scan_limit"]
        if benchmark == "tpcc":
            keys += ["neworder_remote_ratio", "payment_remote_ratio"]
            template = make_tpcc_logfile_name_template(**{key: args[key] for key in keys})
            root = log_dir / "tpcc"
        else:
            keys += ["read_only_ratio", "read_write_ratio", "cross_ratio", "zipf_theta", "num_key"]
            template = make_ycsb_logfile_name_template(**{key: args[key] for key in keys})
            root = log_dir / "ycsb"
        for host_id in range(args["host_num"]):
            yield root / template.substitute(host_id=host_id)


def records(paths):
    for path in paths:
        if not path.is_file():
            continue
        try:
            record = parse_tpcc_log(path)
            if record:
                row = asdict(record); row.update(benchmark="tpcc", workload="tpcc", working_set_size=record.partition_num)
                yield row; continue
        except ValueError:
            pass
        try:
            record = parse_ycsb_log(path)
            if record and record.num_key is not None:
                row = asdict(record)
                row.update(benchmark="ycsb", workload={100: "ycsb_r100", 95: "ycsb_r95", 5: "ycsb_w95", 0: "ycsb_w100"}.get(record.read_write_ratio), working_set_size=record.num_key)
                yield row
        except ValueError:
            pass


def write_csv(rows, path):
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = sorted({key for row in rows for key in row})
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields); writer.writeheader(); writer.writerows(rows)


def aggregate(rows, workloads=None, short=False):
    groups = defaultdict(list)
    for row in rows:
        groups[(row["benchmark"], row["workload"], LABELS.get(row["protocol"], row["protocol"]), row["working_set_size"])].append(row)
    expected = {}
    for benchmark, args in configurations(short=short, workloads=workloads):
        key = (benchmark, args["workload"], args["protocol_label"], args["working_set_size"])
        expected[key] = True
    output = []
    for key in sorted(expected):
        benchmark, workload, protocol, size = key; group = groups.get(key, [])
        row = {"benchmark": benchmark, "workload": workload, "protocol_label": protocol,
               "working_set_size": size, "observed_host_count": len(group), "expected_host_count": 8,
               "complete": len(group) == 8}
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
    parser.add_argument("--log-dir", type=Path, default=Path(EXPERIMENT_LOG_DIR)); parser.add_argument("--output-dir", type=Path, default=Path("results/parsed/e2e_working_set"))
    parser.add_argument("--workload", action="append", choices=("tpcc", *(name for name, _ in YCSB_WORKLOADS)))
    parser.add_argument("--short", action="store_true", help="expect the reduced short-test matrix")
    args = parser.parse_args(); selected = set(args.workload) if args.workload else None
    rows = list(records(expected_paths(args.log_dir, short=args.short, workloads=selected)))
    allowed = selected or {"tpcc", *(name for name, _ in YCSB_WORKLOADS)}
    rows = [r for r in rows if r.get("workload") in allowed
            and r.get("protocol") in {protocol for _, protocol in PROTOCOLS}
            and r.get("gradus_hotset_size") == WORKING_SET_CAPACITY
            and ((r.get("benchmark") == "tpcc" and r.get("neworder_ratio") == 90 and r.get("payment_ratio") == 90)
                 or (r.get("benchmark") == "ycsb" and r.get("read_write_ratio") == 95))]
    if args.short:
        expected_sizes = {50000, 600000}
        expected_sizes |= {24, 96}
        rows = [r for r in rows if r.get("working_set_size") in expected_sizes]
    write_csv(rows, args.output_dir / "e2e_working_set_hosts.csv"); write_csv(aggregate(rows, selected, args.short), args.output_dir / "e2e_working_set.csv")
    print(f"parsed {len(rows)} host records into {args.output_dir}")


if __name__ == "__main__":
    main()
