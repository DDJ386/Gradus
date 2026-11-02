"""Run the Gradus promotion effectiveness sweep over YCSB skew."""

import argparse
from dataclasses import dataclass
from itertools import product
from time import sleep

from scripts.runners.run_ycsb import run_ycsb
from scripts.runners.utilities import clear_cxl_memory, kill_exps

EXPERIMENT_LOG_DIR = "results/logs/promotion_effectiveness"
ZIPF_THETAS = (0.0, 0.5, 0.7, 0.9, 0.99)


@dataclass(frozen=True)
class Variant:
    slug: str
    label: str
    sample_probability: float
    local_memory_bytes: int


VARIANTS = (
    Variant("no_promotion", "No Promotion", 0.0, 0),
    Variant("promotion", "Promotion", 0.05, 1024**3),
)


def base_args(variant: Variant, zipf_theta: float, short: bool) -> dict:
    return {
        "host_num": 8, "worker_num": 3, "partition_num": 24,
        "log_path": "", "wal_group_commit_time": 0, "wal_group_commit_size": 0,
        "time_to_cooldown": 0, "cxl_worker_group_size": 3,
        "cxl_trans_entry_size": 8192, "cxl_trans_entry_num": 512,
        "hw_cc_budget": 40 * 1024 * 1024, "pasha_move_out_budget_mode": "records",
        "pasha_record_budget": 2_097_152, "protocol": "hot_2pl-cold_2pl",
        "gradus_hotset_sample_probability": 0.5, "gradus_hotset_window_ms": 5000,
        "gradus_hotset_heap_capacity": 1048576, "gradus_hotset_size": 2_097_152,
        "gradus_hotset_sample_ring_capacity": 1048576,
        "gradus_hotset_sketch_width": 2097152, "gradus_hotset_sketch_depth": 8,
        "gradus_hotset_sample_decay_shift": 1, "gradus_hotset_reuse_difference_rate": 0.05,
        "gradus_promotion_sample_probability": variant.sample_probability,
        "gradus_promotion_local_memory_bytes": variant.local_memory_bytes,
        "gradus_promotion_max_slots": 1048576,
        "gradus_promotion_local_sketch_width": 2048, "gradus_promotion_local_sketch_depth": 4,
        "gradus_promotion_remote_sketch_width": 2048, "gradus_promotion_remote_sketch_depth": 4,
        "gradus_promotion_sketch_decay_interval_ms": 1000,
        "gradus_promotion_sketch_decay_shift": 1, "gradus_promotion_clock_scan_limit": 1024,
        "query_type": "rmw", "read_only_ratio": 0, "read_write_ratio": 95,
        "cross_ratio": 0, "zipf_theta": zipf_theta, "num_key": 100000,
        "time_to_run": 10 if short else 60, "time_to_warmup": 5 if short else 50,
        "debug": False,
    }


def configurations(short=False, zipf_thetas=None):
    thetas = (ZIPF_THETAS[0], ZIPF_THETAS[-1]) if short else ZIPF_THETAS
    if zipf_thetas is not None:
        thetas = tuple(theta for theta in thetas if theta in zipf_thetas)
    for theta, variant in product(thetas, VARIANTS):
        args = base_args(variant, theta, short)
        args.update(workload="ycsb_r95", variant_slug=variant.slug,
                    variant_label=variant.label, locality_parameter=theta)
        yield args


def run(repeat_count=1, short=False, dry_run=False, zipf_thetas=None):
    metadata = {"workload", "variant_slug", "variant_label", "locality_parameter"}
    for repeat in range(1, repeat_count + 1):
        for args in configurations(short, zipf_thetas):
            runner_args = {key: value for key, value in args.items() if key not in metadata}
            runner_args["log_dir"] = f"{EXPERIMENT_LOG_DIR}/repeat-{repeat:03d}/{args['variant_slug']}"
            print(f"[{repeat}/{repeat_count}] {args['variant_label']} zipf={args['locality_parameter']}")
            if dry_run:
                print(runner_args)
                continue
            kill_exps()
            clear_cxl_memory()
            sleep(3)
            run_ycsb(**runner_args)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repeat-count", type=int, default=1)
    parser.add_argument("--short", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--zipf", action="append", type=float, choices=ZIPF_THETAS)
    args = parser.parse_args()
    if args.repeat_count < 1:
        parser.error("--repeat-count must be positive")
    run(args.repeat_count, args.short, args.dry_run, set(args.zipf) if args.zipf else None)


if __name__ == "__main__":
    main()
