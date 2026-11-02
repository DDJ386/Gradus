"""Sweep YCSB key count with a fixed 100 MiB TwoPLPasha HCR."""

import argparse
from pathlib import Path
from time import sleep

from scripts.runners.run_tpcc import run_tpcc
from scripts.runners.run_ycsb import run_ycsb
from scripts.runners.utilities import clear_cxl_memory, kill_exps


HCR_SIZE_BYTES = 100 * 1024 * 1024
YCSB_KEY_COUNTS = (50000, 100000, 200000, 400000, 600000)
WORKLOADS = ("tpcc", "ycsb_r50")
EXPERIMENT_LOG_DIR = Path("results/logs/twopl_pasha_key_count_metrics")


def base_args(log_dir: Path) -> dict:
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
        "cxl_trans_entry_size": 128,
        "cxl_trans_entry_num": 512,
        "hw_cc_budget": HCR_SIZE_BYTES,
        "pasha_move_out_budget_mode": "bytes",
        "pasha_record_budget": 1,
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
                   key_counts: set[int] | None = None,
                   repeat: int = 1, repeat_count: int = 1):
    selected_workloads = workloads or set(WORKLOADS)
    selected = (YCSB_KEY_COUNTS[0], YCSB_KEY_COUNTS[-1]) if short else YCSB_KEY_COUNTS
    if key_counts is not None:
        selected = tuple(value for value in selected if value in key_counts)

    if "tpcc" in selected_workloads:
        log_dir = EXPERIMENT_LOG_DIR / "tpcc"
        if repeat_count > 1:
            log_dir /= f"repeat-{repeat:03d}"
        args = base_args(log_dir)
        args.update(
            query_type="mixed",
            neworder_remote_ratio=90,
            payment_remote_ratio=90,
            check_consistency=False,
            time_to_run=10 if short else 120,
            time_to_warmup=5 if short else 100,
        )
        yield "tpcc", None, args

    if "ycsb_r50" not in selected_workloads:
        return
    for key_count in selected:
        log_dir = EXPERIMENT_LOG_DIR / f"keys-{key_count}"
        if repeat_count > 1:
            log_dir /= f"repeat-{repeat:03d}"
        args = base_args(log_dir)
        args.update(
            query_type="rmw",
            read_only_ratio=0,
            read_write_ratio=50,
            cross_ratio=100,
            zipf_theta=0.99,
            num_key=key_count,
            time_to_run=10 if short else 120,
            time_to_warmup=5 if short else 100,
        )
        yield "ycsb_r50", key_count, args


def run(*, repeat_count: int = 1, dry_run: bool = False, short: bool = False,
        workloads: set[str] | None = None, key_counts: set[int] | None = None) -> None:
    for repeat in range(1, repeat_count + 1):
        for workload, key_count, args in configurations(
            short=short, workloads=workloads, key_counts=key_counts,
            repeat=repeat, repeat_count=repeat_count
        ):
            label = "TPCC" if workload == "tpcc" else f"YCSB 50R/50W keys={key_count}"
            print(f"[{repeat}/{repeat_count}] {label} TwoPLPasha hcr={HCR_SIZE_BYTES} bytes")
            if dry_run:
                print(args)
                continue
            kill_exps()
            clear_cxl_memory()
            sleep(3)
            (run_tpcc if workload == "tpcc" else run_ycsb)(**args)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repeat-count", type=int, default=1)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--short", action="store_true", help="run TPCC and the two key-count endpoints for 10 seconds")
    parser.add_argument("--workload", action="append", choices=WORKLOADS)
    parser.add_argument("--key-count", action="append", type=int, choices=YCSB_KEY_COUNTS)
    args = parser.parse_args()
    if args.repeat_count < 1:
        parser.error("--repeat-count must be positive")
    run(
        repeat_count=args.repeat_count,
        dry_run=args.dry_run,
        short=args.short,
        workloads=set(args.workload) if args.workload else None,
        key_counts=set(args.key_count) if args.key_count else None,
    )


if __name__ == "__main__":
    main()
