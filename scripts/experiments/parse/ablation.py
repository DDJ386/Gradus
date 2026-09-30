"""Parse Gradus ablation logs into host, run, and aggregate CSV files."""

import argparse
import csv
import math
from collections import defaultdict
from dataclasses import asdict
from pathlib import Path

from scripts.common import make_tpcc_logfile_name_template, make_ycsb_logfile_name_template
from scripts.experiments.run.ablation import (
    EXPERIMENT_LOG_DIR,
    TPCC_WORKLOADS,
    VARIANTS,
    YCSB_WORKLOADS,
    configurations,
)
from scripts.parse.parse_tpcc import parse_log_file as parse_tpcc_log
from scripts.parse.parse_ycsb import parse_log_file as parse_ycsb_log


COMMON_NAME_KEYS = (
    "protocol",
    "host_num",
    "partition_num",
    "worker_num",
    "query_type",
    "gradus_hotset_sample_probability",
    "gradus_hotset_window_ms",
    "gradus_hotset_heap_capacity",
    "gradus_hotset_size",
    "gradus_hotset_sketch_width",
    "gradus_hotset_sketch_depth",
    "gradus_hotset_sample_decay_shift",
    "gradus_promotion_sample_probability",
    "gradus_promotion_local_memory_bytes",
    "gradus_promotion_max_slots",
    "gradus_promotion_local_sketch_width",
    "gradus_promotion_local_sketch_depth",
    "gradus_promotion_remote_sketch_width",
    "gradus_promotion_remote_sketch_depth",
    "gradus_promotion_sketch_decay_interval_ms",
    "gradus_promotion_sketch_decay_shift",
    "gradus_promotion_clock_scan_limit",
)


def expected_records(
    log_dir: Path,
    *,
    repeat_count: int,
    short: bool,
    workloads: set[str] | None,
):
    for repeat in range(1, repeat_count + 1):
        for benchmark, args in configurations(short=short, workloads=workloads):
            if benchmark == "tpcc":
                keys = (*COMMON_NAME_KEYS, "neworder_remote_ratio", "payment_remote_ratio")
                template = make_tpcc_logfile_name_template(
                    **{key: args[key] for key in keys}
                )
            else:
                keys = (
                    *COMMON_NAME_KEYS,
                    "read_only_ratio",
                    "read_write_ratio",
                    "cross_ratio",
                    "zipf_theta",
                    "num_key",
                )
                template = make_ycsb_logfile_name_template(
                    **{key: args[key] for key in keys}
                )
            root = log_dir / f"repeat-{repeat:03d}" / args["variant_slug"]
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
            variant_slug=args["variant_slug"],
            variant_label=args["variant_label"],
            repeat=repeat,
            cxl_worker_group_size=args["cxl_worker_group_size"],
        )
        yield row


def population_stddev(values: list[float]) -> float:
    mean = sum(values) / len(values)
    return math.sqrt(sum((value - mean) ** 2 for value in values) / len(values))


def aggregate_runs(rows: list[dict], expected) -> list[dict]:
    groups = defaultdict(list)
    for row in rows:
        key = (row["benchmark"], row["workload"], row["variant_slug"], row["repeat"])
        groups[key].append(row)

    expected_groups = {}
    for benchmark, args, repeat, _path in expected:
        key = (benchmark, args["workload"], args["variant_slug"], repeat)
        expected_groups[key] = args

    output = []
    for key in sorted(expected_groups):
        benchmark, workload, variant_slug, repeat = key
        args = expected_groups[key]
        group = groups.get(key, [])
        throughput = [float(row["throughput"]) for row in group]
        row = {
            "benchmark": benchmark,
            "workload": workload,
            "variant_slug": variant_slug,
            "variant_label": args["variant_label"],
            "repeat": repeat,
            "read_write_ratio": args.get("read_write_ratio"),
            "zipf_theta": args.get("zipf_theta"),
            "hcr_size": args["gradus_hotset_size"],
            "observed_host_count": len(group),
            "expected_host_count": args["host_num"],
            "complete": len(group) == args["host_num"],
        }
        if throughput:
            row["throughput"] = sum(throughput)
            row["throughput_host_stddev"] = population_stddev(throughput)
        message_wait = [
            float(host["message_wait"])
            for host in group
            if host.get("message_wait") is not None
        ]
        if message_wait:
            row["message_wait"] = sum(message_wait) / len(message_wait)
        for metric in ("p50_latency", "p99_latency"):
            values = [float(host[metric]) for host in group if host.get(metric) is not None]
            if values:
                row[metric] = sum(values) / len(values)
        output.append(row)
    return output


def aggregate_repeats(run_rows: list[dict], repeat_count: int) -> list[dict]:
    groups = defaultdict(list)
    for row in run_rows:
        key = (row["benchmark"], row["workload"], row["variant_slug"])
        groups[key].append(row)

    output = []
    variant_order = {variant.slug: index for index, variant in enumerate(VARIANTS)}
    for key in sorted(groups, key=lambda item: (item[0], item[1], variant_order[item[2]])):
        benchmark, workload, variant_slug = key
        group = groups[key]
        complete_runs = [row for row in group if row["complete"]]
        row = {
            "benchmark": benchmark,
            "workload": workload,
            "variant_slug": variant_slug,
            "variant_label": group[0]["variant_label"],
            "read_write_ratio": group[0]["read_write_ratio"],
            "zipf_theta": group[0]["zipf_theta"],
            "hcr_size": group[0]["hcr_size"],
            "observed_repeat_count": len(complete_runs),
            "expected_repeat_count": repeat_count,
            "complete": len(complete_runs) == repeat_count,
        }
        for metric in ("throughput", "message_wait", "p50_latency", "p99_latency"):
            values = [float(item[metric]) for item in complete_runs if metric in item]
            if values:
                row[metric] = sum(values) / len(values)
                row[f"{metric}_repeat_stddev"] = population_stddev(values)
        output.append(row)
    return output


def write_csv(rows: list[dict], output: Path) -> None:
    output.parent.mkdir(parents=True, exist_ok=True)
    fields = sorted({key for row in rows for key in row})
    with output.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--log-dir", type=Path, default=Path(EXPERIMENT_LOG_DIR))
    parser.add_argument("--output-dir", type=Path, default=Path("results/parsed/ablation"))
    parser.add_argument("--repeat-count", type=int, default=1)
    parser.add_argument("--short", action="store_true", help="expect the reduced short-test matrix")
    parser.add_argument(
        "--workload",
        action="append",
        choices=(*(name for name, _ in TPCC_WORKLOADS), *(name for name, _, _ in YCSB_WORKLOADS)),
        help="parse only this workload; repeat the option to select multiple",
    )
    args = parser.parse_args()
    if args.repeat_count < 1:
        parser.error("--repeat-count must be positive")
    workloads = set(args.workload) if args.workload else None
    expected = list(
        expected_records(
            args.log_dir,
            repeat_count=args.repeat_count,
            short=args.short,
            workloads=workloads,
        )
    )
    hosts = list(host_records(expected))
    runs = aggregate_runs(hosts, expected)
    aggregates = aggregate_repeats(runs, args.repeat_count)
    write_csv(hosts, args.output_dir / "ablation_hosts.csv")
    write_csv(runs, args.output_dir / "ablation_runs.csv")
    write_csv(aggregates, args.output_dir / "ablation.csv")
    print(
        f"parsed {len(hosts)} host records and {len(runs)} runs into "
        f"{args.output_dir}"
    )


if __name__ == "__main__":
    main()
