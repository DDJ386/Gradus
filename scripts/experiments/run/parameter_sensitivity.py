"""Run the Gradus parameter-sensitivity experiment."""

import argparse
from dataclasses import dataclass
from itertools import product
from time import sleep

from scripts.runners.run_tpcc import run_tpcc
from scripts.runners.run_ycsb import run_ycsb
from scripts.runners.utilities import clear_cxl_memory, kill_exps


EXPERIMENT_LOG_DIR = "results/logs/parameter_sensitivity"
HOTSET_SIZES = (0, 8192, 32768, 131072, 524288, 2097152)
HOTSET_SAMPLE_PROBABILITIES = (0.0, 0.01, 0.05, 0.1, 0.5, 1.0)
PROMOTION_LOCAL_MEMORY_BYTES = (
    0,
    16 * 1024**2,
    64 * 1024**2,
    256 * 1024**2,
    512 * 1024**2,
    1024**3,
)
PROMOTION_SAMPLE_PROBABILITIES = (0.0, 0.01, 0.05, 0.1, 0.5, 1.0)

BASE_HOTSET_SIZE = 2097152
BASE_HOTSET_SAMPLE_PROBABILITY = 0.5
BASE_PROMOTION_LOCAL_MEMORY_BYTES = 1024**3
BASE_PROMOTION_SAMPLE_PROBABILITY = 0.05
PROMOTION_MAX_SLOTS = 1048576
YCSB_WORKLOADS = (
    ("ycsb_r100", 100),
    ("ycsb_r95", 95),
    ("ycsb_r50_w50", 50),
    ("ycsb_w100", 0),
)
WORKLOADS = ("tpcc", *(name for name, _ in YCSB_WORKLOADS))


@dataclass(frozen=True)
class Sweep:
    slug: str
    label: str
    parameter: str
    values: tuple[int | float, ...]


SWEEPS = (
    Sweep("hotset_size", "Hotset size", "gradus_hotset_size", HOTSET_SIZES),
    Sweep(
        "hotset_sample_probability",
        "Hotset sample probability",
        "gradus_hotset_sample_probability",
        HOTSET_SAMPLE_PROBABILITIES,
    ),
    Sweep(
        "promotion_size",
        "Promotion size",
        "gradus_promotion_local_memory_bytes",
        PROMOTION_LOCAL_MEMORY_BYTES,
    ),
    Sweep(
        "promotion_sample_probability",
        "Promotion sample probability",
        "gradus_promotion_sample_probability",
        PROMOTION_SAMPLE_PROBABILITIES,
    ),
)


def base_args() -> dict:
    return {
        "host_num": 8,
        "worker_num": 3,
        "partition_num": 24,
        "log_path": "",
        "wal_group_commit_time": 0,
        "wal_group_commit_size": 0,
        "time_to_cooldown": 0,
        "cxl_worker_group_size": 3,
        "cxl_trans_entry_size": 8192,
        "cxl_trans_entry_num": 512,
        "hw_cc_budget": 1024 * 1024 * 40,
        "pasha_move_out_budget_mode": "records",
        "pasha_record_budget": BASE_HOTSET_SIZE,
        "protocol": "hot_2pl-cold_2pl",
        "gradus_hotset_sample_probability": BASE_HOTSET_SAMPLE_PROBABILITY,
        "gradus_hotset_window_ms": 5000,
        "gradus_hotset_heap_capacity": 1048576,
        "gradus_hotset_size": BASE_HOTSET_SIZE,
        "gradus_hotset_sample_ring_capacity": 1048576,
        "gradus_hotset_sketch_width": 2097152,
        "gradus_hotset_sketch_depth": 8,
        "gradus_hotset_sample_decay_shift": 1,
        "gradus_hotset_reuse_difference_rate": 0.05,
        "gradus_promotion_sample_probability": BASE_PROMOTION_SAMPLE_PROBABILITY,
        "gradus_promotion_local_memory_bytes": BASE_PROMOTION_LOCAL_MEMORY_BYTES,
        "gradus_promotion_max_slots": PROMOTION_MAX_SLOTS,
        "gradus_promotion_local_sketch_width": 2048,
        "gradus_promotion_local_sketch_depth": 4,
        "gradus_promotion_remote_sketch_width": 2048,
        "gradus_promotion_remote_sketch_depth": 4,
        "gradus_promotion_sketch_decay_interval_ms": 1000,
        "gradus_promotion_sketch_decay_shift": 1,
        "gradus_promotion_clock_scan_limit": 1024,
        "debug": False,
    }


def configurations(
    *,
    short: bool = False,
    sweeps: set[str] | None = None,
    workloads: set[str] | None = None,
):
    selected_sweeps = sweeps or {sweep.slug for sweep in SWEEPS}
    selected_workloads = workloads or set(WORKLOADS)
    ycsb_ratios = dict(YCSB_WORKLOADS)
    for workload, sweep in product(WORKLOADS, SWEEPS):
        if workload not in selected_workloads or sweep.slug not in selected_sweeps:
            continue
        values = (sweep.values[0], sweep.values[-1]) if short else sweep.values
        for value in values:
            args = base_args()
            args[sweep.parameter] = value
            if workload == "tpcc":
                benchmark = "tpcc"
                args.update(
                    query_type="mixed",
                    neworder_remote_ratio=90,
                    payment_remote_ratio=90,
                    check_consistency=False,
                    time_to_run=10 if short else 40,
                    time_to_warmup=5 if short else 20,
                )
            else:
                benchmark = "ycsb"
                args.update(
                    query_type="rmw",
                    read_only_ratio=0,
                    read_write_ratio=ycsb_ratios[workload],
                    cross_ratio=100,
                    zipf_theta=0.99,
                    num_key=100000,
                    time_to_run=10 if short else 60,
                    time_to_warmup=5 if short else 50,
                )
            args.update(
                workload=workload,
                sweep_slug=sweep.slug,
                sweep_label=sweep.label,
                parameter_name=sweep.parameter,
                parameter_value=value,
            )
            yield benchmark, args


def run(
    repeat_count: int = 1,
    dry_run: bool = False,
    short: bool = False,
    sweeps: set[str] | None = None,
    workloads: set[str] | None = None,
) -> None:
    metadata = {"workload", "sweep_slug", "sweep_label", "parameter_name", "parameter_value"}
    for repeat in range(1, repeat_count + 1):
        for benchmark, args in configurations(short=short, sweeps=sweeps, workloads=workloads):
            runner_args = {key: value for key, value in args.items() if key not in metadata}
            runner_args["log_dir"] = (
                f"{EXPERIMENT_LOG_DIR}/repeat-{repeat:03d}/"
                f"{args['workload']}/{args['sweep_slug']}"
            )
            print(
                f"[{repeat}/{repeat_count}] {args['workload']} {args['sweep_label']} "
                f"{args['parameter_value']}"
            )
            if dry_run:
                print(runner_args)
                continue
            kill_exps()
            clear_cxl_memory()
            sleep(3)
            (run_tpcc if benchmark == "tpcc" else run_ycsb)(**runner_args)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repeat-count", type=int, default=1)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument(
        "--short",
        action="store_true",
        help="run the two endpoints of every sweep for 10s/5s",
    )
    parser.add_argument(
        "--sweep",
        action="append",
        choices=tuple(sweep.slug for sweep in SWEEPS),
        help="run only this sweep; repeat the option to select multiple",
    )
    parser.add_argument(
        "--workload",
        action="append",
        choices=WORKLOADS,
        help="run only this workload; repeat the option to select multiple",
    )
    args = parser.parse_args()
    if args.repeat_count < 1:
        parser.error("--repeat-count must be positive")
    run(
        repeat_count=args.repeat_count,
        dry_run=args.dry_run,
        short=args.short,
        sweeps=set(args.sweep) if args.sweep else None,
        workloads=set(args.workload) if args.workload else None,
    )


if __name__ == "__main__":
    main()
