"""Run TwoPLPasha HCR-size sweeps for stable message rate and CXL-table hit rate."""

import argparse
from pathlib import Path
from time import sleep

from scripts.runners.run_tpcc import run_tpcc
from scripts.runners.run_ycsb import run_ycsb
from scripts.runners.utilities import clear_cxl_memory, kill_exps


HCR_CAPACITIES = (512, 2048, 8192, 32768, 131072, 524288, 2097152, 8388608)
WORKLOADS = ("tpcc", "ycsb_r50")
EXPERIMENT_LOG_DIR = Path("results/logs/twopl_pasha_hcr_metrics")


def base_args(capacity: int, log_dir: Path) -> dict:
    return {
        "host_num": 8,
        "worker_num": 3,
        "partition_num": 24,
        "log_dir": str(log_dir),
        "log_path": "",
        "wal_group_commit_time": 0,
        "wal_group_commit_size": 0,
        "time_to_cooldown": 0,
        "cxl_worker_group_size": 3,
        "cxl_trans_entry_size": 8192,
        "cxl_trans_entry_num": 512,
        "hw_cc_budget": 40 * 1024 * 1024,
        "pasha_move_out_budget_mode": "records",
        "pasha_record_budget": capacity,
        "protocol": "TwoPLPasha",
        "gradus_hotset_sample_probability": 0.0,
        "gradus_hotset_window_ms": 5000,
        "gradus_hotset_heap_capacity": 1024,
        "gradus_hotset_size": 1024,
        "gradus_hotset_sample_ring_capacity": 1048576,
        "gradus_hotset_sketch_width": 2048,
        "gradus_hotset_sketch_depth": 4,
        "gradus_hotset_sample_decay_shift": 1,
        "gradus_hotset_reuse_difference_rate": 0.05,
        "debug": False,
    }


def configurations(*, short: bool = False, workloads: set[str] | None = None,
                   capacities: set[int] | None = None, repeat: int = 1,
                   repeat_count: int = 1):
    selected_capacities = (HCR_CAPACITIES[0], HCR_CAPACITIES[-1]) if short else HCR_CAPACITIES
    if capacities is not None:
        selected_capacities = tuple(value for value in selected_capacities if value in capacities)
    selected_workloads = workloads or set(WORKLOADS)

    for workload in WORKLOADS:
        if workload not in selected_workloads:
            continue
        for capacity in selected_capacities:
            log_dir = EXPERIMENT_LOG_DIR / workload / f"hcr-{capacity}"
            if repeat_count > 1:
                log_dir /= f"repeat-{repeat:03d}"
            args = base_args(capacity, log_dir)
            if workload == "tpcc":
                args.update(
                    query_type="mixed",
                    neworder_remote_ratio=90,
                    payment_remote_ratio=90,
                    check_consistency=False,
                    time_to_run=10 if short else 120,
                    time_to_warmup=5 if short else 100,
                )
                yield "tpcc", workload, capacity, args
            else:
                args.update(
                    query_type="rmw",
                    read_only_ratio=0,
                    read_write_ratio=50,
                    cross_ratio=100,
                    zipf_theta=0.99,
                    num_key=100000,
                    time_to_run=10 if short else 120,
                    time_to_warmup=5 if short else 100,
                )
                yield "ycsb", workload, capacity, args


def run(*, repeat_count: int = 1, dry_run: bool = False, short: bool = False,
        workloads: set[str] | None = None, capacities: set[int] | None = None) -> None:
    for repeat in range(1, repeat_count + 1):
        for benchmark, workload, capacity, args in configurations(
            short=short, workloads=workloads, capacities=capacities,
            repeat=repeat, repeat_count=repeat_count
        ):
            print(f"[{repeat}/{repeat_count}] {workload} TwoPLPasha hcr={capacity} records")
            if dry_run:
                print(args)
                continue
            kill_exps()
            clear_cxl_memory()
            sleep(3)
            (run_tpcc if benchmark == "tpcc" else run_ycsb)(**args)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repeat-count", type=int, default=1)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--short", action="store_true", help="run only the two capacity endpoints for 10 seconds")
    parser.add_argument("--workload", action="append", choices=WORKLOADS)
    parser.add_argument("--capacity", action="append", type=int, choices=HCR_CAPACITIES)
    args = parser.parse_args()
    if args.repeat_count < 1:
        parser.error("--repeat-count must be positive")
    run(
        repeat_count=args.repeat_count,
        dry_run=args.dry_run,
        short=args.short,
        workloads=set(args.workload) if args.workload else None,
        capacities=set(args.capacity) if args.capacity else None,
    )


if __name__ == "__main__":
    main()
