"""Parse Gradus parameter-sensitivity logs into host, run, and aggregate CSV files."""

import argparse
import csv
import math
from collections import defaultdict
from dataclasses import asdict
from pathlib import Path

from scripts.common import make_tpcc_logfile_name_template, make_ycsb_logfile_name_template
from scripts.experiments.run.parameter_sensitivity import (
    EXPERIMENT_LOG_DIR,
    SWEEPS,
    WORKLOADS,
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
    sweeps: set[str] | None,
    workloads: set[str] | None,
):
    for repeat in range(1, repeat_count + 1):
        for benchmark, args in configurations(short=short, sweeps=sweeps, workloads=workloads):
            if benchmark == "tpcc":
                keys = (*COMMON_NAME_KEYS, "neworder_remote_ratio", "payment_remote_ratio")
                template = make_tpcc_logfile_name_template(**{key: args[key] for key in keys})
            else:
                keys = (
                    *COMMON_NAME_KEYS,
                    "read_only_ratio",
                    "read_write_ratio",
                    "cross_ratio",
                    "zipf_theta",
                    "num_key",
                )
                template = make_ycsb_logfile_name_template(**{key: args[key] for key in keys})
            root = (
                log_dir
                / f"repeat-{repeat:03d}"
                / args["workload"]
                / args["sweep_slug"]
            )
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
        row.update(
            benchmark=benchmark,
            workload=args["workload"],
            sweep_slug=args["sweep_slug"],
            sweep_label=args["sweep_label"],
            parameter_name=args["parameter_name"],
            parameter_value=args["parameter_value"],
            repeat=repeat,
        )
        yield row


def population_stddev(values: list[float]) -> float:
    mean = sum(values) / len(values)
    return math.sqrt(sum((value - mean) ** 2 for value in values) / len(values))


def aggregate_runs(rows: list[dict], expected) -> list[dict]:
    groups = defaultdict(list)
    for row in rows:
        key = (
            row["benchmark"],
            row["workload"],
            row["sweep_slug"],
            row["parameter_value"],
            row["repeat"],
        )
        groups[key].append(row)

    expected_groups = {}
    for benchmark, args, repeat, _path in expected:
        key = (benchmark, args["workload"], args["sweep_slug"], args["parameter_value"], repeat)
        expected_groups[key] = args

    output = []
    sweep_order = {sweep.slug: index for index, sweep in enumerate(SWEEPS)}
    for key in sorted(
        expected_groups,
        key=lambda item: (WORKLOADS.index(item[1]), sweep_order[item[2]], item[3], item[4]),
    ):
        benchmark, workload, sweep_slug, parameter_value, repeat = key
        args = expected_groups[key]
        group = groups.get(key, [])
        throughput = [float(row["throughput"]) for row in group]
        abort_rate = [float(row["abort_rate"]) for row in group]
        row = {
            "benchmark": benchmark,
            "workload": workload,
            "sweep_slug": sweep_slug,
            "sweep_label": args["sweep_label"],
            "parameter_name": args["parameter_name"],
            "parameter_value": parameter_value,
            "repeat": repeat,
            "observed_host_count": len(group),
            "expected_host_count": args["host_num"],
            "complete": len(group) == args["host_num"],
        }
        if throughput:
            row["throughput"] = sum(throughput)
            row["throughput_host_stddev"] = population_stddev(throughput)
        if abort_rate:
            row["abort_rate"] = sum(abort_rate) / len(abort_rate)
            row["abort_rate_host_stddev"] = population_stddev(abort_rate)
        output.append(row)
    return output


def aggregate_repeats(run_rows: list[dict], repeat_count: int) -> list[dict]:
    groups = defaultdict(list)
    for row in run_rows:
        key = (row["benchmark"], row["workload"], row["sweep_slug"], row["parameter_value"])
        groups[key].append(row)

    output = []
    sweep_order = {sweep.slug: index for index, sweep in enumerate(SWEEPS)}
    for key in sorted(
        groups,
        key=lambda item: (WORKLOADS.index(item[1]), sweep_order[item[2]], item[3]),
    ):
        benchmark, workload, sweep_slug, parameter_value = key
        group = groups[key]
        complete_runs = [row for row in group if row["complete"]]
        row = {
            "benchmark": benchmark,
            "workload": workload,
            "sweep_slug": sweep_slug,
            "sweep_label": group[0]["sweep_label"],
            "parameter_name": group[0]["parameter_name"],
            "parameter_value": parameter_value,
            "observed_repeat_count": len(complete_runs),
            "expected_repeat_count": repeat_count,
            "complete": len(complete_runs) == repeat_count,
        }
        for metric in ("throughput", "abort_rate"):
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
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("results/parsed/parameter_sensitivity"),
    )
    parser.add_argument("--repeat-count", type=int, default=1)
    parser.add_argument(
        "--short",
        action="store_true",
        help="expect the two endpoints of every sweep",
    )
    parser.add_argument(
        "--sweep",
        action="append",
        choices=tuple(sweep.slug for sweep in SWEEPS),
        help="parse only this sweep; repeat the option to select multiple",
    )
    parser.add_argument(
        "--workload",
        action="append",
        choices=WORKLOADS,
        help="parse only this workload; repeat the option to select multiple",
    )
    args = parser.parse_args()
    if args.repeat_count < 1:
        parser.error("--repeat-count must be positive")
    selected_sweeps = set(args.sweep) if args.sweep else None
    expected = list(
        expected_records(
            args.log_dir,
            repeat_count=args.repeat_count,
            short=args.short,
            sweeps=selected_sweeps,
            workloads=set(args.workload) if args.workload else None,
        )
    )
    hosts = list(host_records(expected))
    runs = aggregate_runs(hosts, expected)
    aggregates = aggregate_repeats(runs, args.repeat_count)
    write_csv(hosts, args.output_dir / "parameter_sensitivity_hosts.csv")
    write_csv(runs, args.output_dir / "parameter_sensitivity_runs.csv")
    write_csv(aggregates, args.output_dir / "parameter_sensitivity.csv")
    print(
        f"parsed {len(hosts)} host records and {len(runs)} runs into "
        f"{args.output_dir}"
    )


if __name__ == "__main__":
    main()
