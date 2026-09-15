"""Run the Gradus dual-path contention sweep."""

import argparse
from dataclasses import dataclass
from itertools import product
from time import sleep

from scripts.runners.run_ycsb import run_ycsb
from scripts.runners.utilities import clear_cxl_memory, kill_exps

EXPERIMENT_LOG_DIR = "results/logs/contention"
CROSS_RATIOS = (0, 10, 25, 50, 75, 100)
HCR_SIZE = 2_097_152


@dataclass(frozen=True)
class Variant:
    slug: str
    label: str
    hotset_probability: float
    worker_group_size: int


VARIANTS = (
    Variant("ownership", "Ownership", 0.0, 1),
    Variant("anycast", "Ownership + Anycast", 0.0, 3),
    Variant("hotset", "Ownership + Anycast + Hotset", 0.5, 3),
)


def base_args(variant: Variant, cross_ratio: int, short: bool) -> dict:
    return {
        "host_num": 8, "worker_num": 3, "partition_num": 24,
        "log_path": "", "wal_group_commit_time": 0, "wal_group_commit_size": 0,
        "time_to_cooldown": 0, "cxl_worker_group_size": variant.worker_group_size,
        "cxl_trans_entry_size": 8192, "cxl_trans_entry_num": 512,
        "hw_cc_budget": 40 * 1024 * 1024, "pasha_move_out_budget_mode": "records",
        "pasha_record_budget": HCR_SIZE, "protocol": "hot_2pl-cold_2pl",
        "gradus_hotset_sample_probability": variant.hotset_probability,
        "gradus_hotset_window_ms": 5000, "gradus_hotset_heap_capacity": 1048576,
        "gradus_hotset_size": HCR_SIZE, "gradus_hotset_sample_ring_capacity": 1048576,
        "gradus_hotset_sketch_width": 2097152, "gradus_hotset_sketch_depth": 8,
        "gradus_hotset_sample_decay_shift": 1, "gradus_hotset_reuse_difference_rate": 0.05,
        "gradus_promotion_sample_probability": 0.0,
        "gradus_promotion_local_memory_bytes": 0, "gradus_promotion_max_slots": 65536,
        "gradus_promotion_local_sketch_width": 2048, "gradus_promotion_local_sketch_depth": 4,
        "gradus_promotion_remote_sketch_width": 2048, "gradus_promotion_remote_sketch_depth": 4,
        "gradus_promotion_sketch_decay_interval_ms": 1000,
        "gradus_promotion_sketch_decay_shift": 1, "gradus_promotion_clock_scan_limit": 1024,
        "query_type": "rmw", "read_only_ratio": 0, "read_write_ratio": 50,
        "cross_ratio": cross_ratio, "zipf_theta": 0.99, "num_key": 100000,
        "time_to_run": 10 if short else 60, "time_to_warmup": 5 if short else 50, "debug": False,
    }


def configurations(short: bool = False, cross_ratios: set[int] | None = None):
    ratios = (CROSS_RATIOS[0], CROSS_RATIOS[-1]) if short else CROSS_RATIOS
    if cross_ratios is not None:
        ratios = tuple(ratio for ratio in ratios if ratio in cross_ratios)
    for ratio, variant in product(ratios, VARIANTS):
        args = base_args(variant, ratio, short)
        args.update(workload="ycsb_r50_w50", variant_slug=variant.slug,
                    variant_label=variant.label, contention_ratio=ratio)
        yield args


def run(repeat_count=1, short=False, dry_run=False, ratios=None):
    for repeat in range(1, repeat_count + 1):
        for args in configurations(short, ratios):
            runner_args = {key: value for key, value in args.items()
                           if key not in {"workload", "variant_slug", "variant_label", "contention_ratio"}}
            runner_args["log_dir"] = f"{EXPERIMENT_LOG_DIR}/repeat-{repeat:03d}/{args['variant_slug']}"
            print(f"[{repeat}/{repeat_count}] {args['variant_label']} cross_ratio={args['contention_ratio']}")
            if dry_run:
                print(runner_args)
                continue
            kill_exps(); clear_cxl_memory(); sleep(3)
            run_ycsb(**runner_args)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repeat-count", type=int, default=1)
    parser.add_argument("--short", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--cross-ratio", action="append", type=int, choices=CROSS_RATIOS)
    args = parser.parse_args()
    if args.repeat_count < 1:
        parser.error("--repeat-count must be positive")
    run(args.repeat_count, args.short, args.dry_run, set(args.cross_ratio) if args.cross_ratio else None)


if __name__ == "__main__":
    main()
