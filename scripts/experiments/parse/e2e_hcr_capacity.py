"""Parse HCR-capacity logs into host-level and aggregate CSV files."""

import argparse
import csv
import math
from collections import defaultdict
from dataclasses import asdict
from pathlib import Path

from scripts.parse.parse_tpcc import parse_log_file as parse_tpcc_log
from scripts.parse.parse_ycsb import parse_log_file as parse_ycsb_log
from scripts.experiments.run.e2e_hcr_capacity import EXPERIMENT_LOG_DIR, HCR_CAPACITIES, configurations
from scripts.common import make_tpcc_logfile_name_template, make_ycsb_logfile_name_template


PROTOCOL_LABELS = {"Sundial": "Sundial", "TwoPLPasha": "Tigon", "hot_2pl-cold_2pl": "Gradus"}


def expected_paths(log_dir: Path, *, short: bool, workloads: set[str] | None):
    for benchmark, args in configurations(short=short, workloads=workloads):
        if benchmark == "tpcc":
            template = make_tpcc_logfile_name_template(**{key: args[key] for key in (
                "protocol", "host_num", "partition_num", "worker_num", "query_type",
                "neworder_remote_ratio", "payment_remote_ratio", "gradus_hotset_sample_probability",
                "gradus_hotset_window_ms", "gradus_hotset_heap_capacity", "gradus_hotset_size",
                "gradus_hotset_sketch_width", "gradus_hotset_sketch_depth", "gradus_hotset_sample_decay_shift",
                "gradus_promotion_sample_probability", "gradus_promotion_local_memory_bytes",
                "gradus_promotion_max_slots", "gradus_promotion_local_sketch_width",
                "gradus_promotion_local_sketch_depth", "gradus_promotion_remote_sketch_width",
                "gradus_promotion_remote_sketch_depth", "gradus_promotion_sketch_decay_interval_ms",
                "gradus_promotion_sketch_decay_shift", "gradus_promotion_clock_scan_limit")})
            root = log_dir / "tpcc"
        else:
            template = make_ycsb_logfile_name_template(**{key: args[key] for key in (
                "protocol", "host_num", "partition_num", "worker_num", "query_type", "read_only_ratio",
                "read_write_ratio", "cross_ratio", "zipf_theta", "gradus_hotset_sample_probability",
                "gradus_hotset_window_ms", "gradus_hotset_heap_capacity", "gradus_hotset_size",
                "gradus_hotset_sketch_width", "gradus_hotset_sketch_depth", "gradus_hotset_sample_decay_shift",
                "gradus_promotion_sample_probability", "gradus_promotion_local_memory_bytes",
                "gradus_promotion_max_slots", "gradus_promotion_local_sketch_width",
                "gradus_promotion_local_sketch_depth", "gradus_promotion_remote_sketch_width",
                "gradus_promotion_remote_sketch_depth", "gradus_promotion_sketch_decay_interval_ms",
                "gradus_promotion_sketch_decay_shift", "gradus_promotion_clock_scan_limit", "num_key")})
            root = log_dir / "ycsb"
        for host_id in range(args["host_num"]):
            yield root / template.substitute(host_id=host_id)


def records(paths):
    for path in paths:
        if not path.is_file():
            continue
        try:
            record = parse_tpcc_log(path)
        except ValueError:
            record = None
        if record is not None:
            row = asdict(record)
            row.update(benchmark="tpcc", workload="tpcc")
            yield row
            continue
        try:
            record = parse_ycsb_log(path)
        except ValueError:
            record = None
        if record is not None:
            row = asdict(record)
            ratio = row["read_write_ratio"]
            row.update(benchmark="ycsb", workload={100: "ycsb_r100", 95: "ycsb_r95", 5: "ycsb_w95", 0: "ycsb_w100"}.get(ratio, f"ycsb_rw{ratio}"))
            yield row


def normalize(row: dict) -> dict:
    protocol = row["protocol"]
    row["protocol_label"] = PROTOCOL_LABELS.get(protocol, protocol)
    # The shared runner filename encodes ghs for every protocol but does not
    # encode pasha_record_budget; this experiment keeps both values equal.
    row["hcr_capacity"] = row.get("gradus_hotset_size")
    return row


def write_csv(rows: list[dict], output: Path) -> None:
    output.parent.mkdir(parents=True, exist_ok=True)
    fields = sorted({key for row in rows for key in row})
    with output.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def aggregate(rows: list[dict], *, expected_only: bool = False,
              workloads: set[str] | None = None, short: bool = False) -> list[dict]:
    groups = defaultdict(list)
    for row in rows:
        groups[(row["benchmark"], row["workload"], row["protocol_label"], row["hcr_capacity"])].append(row)
    expected = {}
    if expected_only:
        for benchmark, args in configurations(short=short, workloads=workloads):
            workload = args["workload"]
            key = (benchmark, workload, args["protocol_label"], args["hcr_capacity"])
            expected[key] = {"benchmark": benchmark, "workload": workload,
                             "protocol_label": args["protocol_label"], "hcr_capacity": args["hcr_capacity"]}
    keys = sorted(expected if expected_only else groups)
    output = []
    for key in keys:
        benchmark, workload, protocol, capacity = key
        group = groups.get(key, [])
        row = {"benchmark": benchmark, "workload": workload, "protocol_label": protocol,
               "hcr_capacity": capacity, "observed_host_count": len(group), "expected_host_count": 8,
               "complete": len(group) == 8}
        throughput = [float(item["throughput"]) for item in group if item.get("throughput") is not None]
        abort = [float(item["abort_rate"]) for item in group if item.get("abort_rate") is not None]
        if throughput:
            row["throughput"] = sum(throughput)
            row["throughput_host_mean"] = sum(throughput) / len(throughput)
            row["throughput_host_stddev"] = math.sqrt(sum((x - row["throughput_host_mean"]) ** 2 for x in throughput) / len(throughput))
        if abort:
            row["abort_rate"] = sum(abort) / len(abort)
            row["abort_rate_host_stddev"] = math.sqrt(sum((x - row["abort_rate"]) ** 2 for x in abort) / len(abort))
        output.append(row)
    return output


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--log-dir", type=Path, default=Path(EXPERIMENT_LOG_DIR))
    parser.add_argument("--output-dir", type=Path, default=Path("results/parsed/e2e_hcr_capacity"))
    parser.add_argument("--short", action="store_true", help="expect the reduced short-test matrix")
    parser.add_argument("--workload", action="append", choices=("tpcc", "ycsb_r100", "ycsb_r95", "ycsb_w95", "ycsb_w100"),
                        help="parse only this workload; repeat the option to select multiple")
    args = parser.parse_args()
    selected_workloads = set(args.workload) if args.workload else None
    rows = [normalize(row) for row in records(expected_paths(args.log_dir, short=args.short, workloads=selected_workloads))]
    rows = [
        row for row in rows
        if row.get("protocol_label") in {"Sundial", "Tigon", "Gradus"}
        and row.get("hcr_capacity") in {512, 2048, 8192, 32768, 131072, 524288, 2097152, 8388608}
        and ((row.get("benchmark") == "tpcc" and row.get("neworder_ratio") == 90 and row.get("payment_ratio") == 90)
             or (row.get("benchmark") == "ycsb" and row.get("read_write_ratio") in {100, 95, 5, 0}))
    ]
    if selected_workloads is not None:
        rows = [row for row in rows if row.get("workload") in selected_workloads]
    if args.short:
        rows = [row for row in rows if row.get("hcr_capacity") in {HCR_CAPACITIES[0], HCR_CAPACITIES[-1]}
                and row.get("workload") in {"tpcc", "ycsb_r95"}]
    write_csv(rows, args.output_dir / "e2e_hcr_capacity_hosts.csv")
    write_csv(aggregate(rows, expected_only=True, workloads=selected_workloads, short=args.short),
              args.output_dir / "e2e_hcr_capacity.csv")
    print(f"parsed {len(rows)} host records into {args.output_dir}")


if __name__ == "__main__":
    main()
