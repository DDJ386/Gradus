"""Run the Gradus feature ablation experiment."""

import argparse
from dataclasses import dataclass
from itertools import product
from time import sleep

from scripts.runners.run_tpcc import run_tpcc
from scripts.runners.run_ycsb import run_ycsb
from scripts.runners.utilities import clear_cxl_memory, kill_exps


EXPERIMENT_LOG_DIR = "results/logs/ablation"
# Ablation isolates feature contributions at one non-binding HCR capacity.
# Capacity scarcity is evaluated separately by the HCR-capacity experiment.
HCR_SIZE = 8388608
PROMOTION_LOCAL_MEMORY_BYTES = 1024**3
YCSB_WORKLOADS = (
    ("ycsb_r50", 50, HCR_SIZE),
    ("ycsb_r95", 95, HCR_SIZE),
)
TPCC_WORKLOADS = (("tpcc", HCR_SIZE),)


@dataclass(frozen=True)
class Variant:
    slug: str
    label: str
    protocol: str
    hotset_sample_probability: float
    promotion_sample_probability: float
    promotion_local_memory_bytes: int
    worker_group_size: int


VARIANTS = (
    Variant("ownership", "Ownership", "hot_2pl-cold_2pl", 0.0, 0.0, 0, 1),
    Variant("anycast", "+ Anycast", "hot_2pl-cold_2pl", 0.0, 0.0, 0, 3),
    Variant("hotset", "+ Hotset", "hot_2pl-cold_2pl", 0.5, 0.0, 0, 3),
    Variant(
        "promotion",
        "+ Promotion",
        "hot_2pl-cold_2pl",
        0.5,
        0.1,
        PROMOTION_LOCAL_MEMORY_BYTES,
        3,
    ),
    Variant("sundial", "Sundial", "Sundial", 0.0, 0.0, 0, 1),
)


def base_args(variant: Variant, hcr_size: int) -> dict:
    return {
        "host_num": 8,
        "worker_num": 3,
        "partition_num": 24,
        "log_path": "",
        "wal_group_commit_time": 0,
        "wal_group_commit_size": 0,
        "time_to_cooldown": 0,
        "cxl_worker_group_size": variant.worker_group_size,
        "cxl_trans_entry_size": 8192,
        "cxl_trans_entry_num": 512,
        # Required by the shared runner, but not an ablation dimension.
        "hw_cc_budget": 1024 * 1024 * 40,
        "pasha_move_out_budget_mode": "records",
        "pasha_record_budget": hcr_size,
        "protocol": variant.protocol,
        "gradus_hotset_sample_probability": variant.hotset_sample_probability,
        "gradus_hotset_window_ms": 5000,
        "gradus_hotset_heap_capacity": 1048576,
        "gradus_hotset_size": hcr_size,
        "gradus_hotset_sample_ring_capacity": 1048576,
        "gradus_hotset_sketch_width": 2097152,
        "gradus_hotset_sketch_depth": 8,
        "gradus_hotset_sample_decay_shift": 1,
        "gradus_hotset_reuse_difference_rate": 0.05,
        "gradus_promotion_sample_probability": variant.promotion_sample_probability,
        "gradus_promotion_local_memory_bytes": variant.promotion_local_memory_bytes,
        "gradus_promotion_max_slots": 65536,
        "gradus_promotion_local_sketch_width": 2048,
        "gradus_promotion_local_sketch_depth": 4,
        "gradus_promotion_remote_sketch_width": 2048,
        "gradus_promotion_remote_sketch_depth": 4,
        "gradus_promotion_sketch_decay_interval_ms": 1000,
        "gradus_promotion_sketch_decay_shift": 1,
        "gradus_promotion_clock_scan_limit": 1024,
        "debug": False,
    }


def configurations(*, short: bool = False, workloads: set[str] | None = None):
    selected = workloads or {*(name for name, _ in TPCC_WORKLOADS), *(name for name, _, _ in YCSB_WORKLOADS)}
    ycsb_workloads = (
        (("ycsb_r50", 50, HCR_SIZE),)
        if short
        else YCSB_WORKLOADS
    )
    tpcc_workloads = TPCC_WORKLOADS
    y_run, y_warm = (10, 5) if short else (60, 50)
    t_run, t_warm = (10, 5) if short else (40, 20)

    for variant, (workload, read_write_ratio, hcr_size) in product(VARIANTS, ycsb_workloads):
        if workload not in selected:
            continue
        args = base_args(variant, hcr_size)
        args.update(
            query_type="rmw",
            read_only_ratio=0,
            read_write_ratio=read_write_ratio,
            cross_ratio=100,
            zipf_theta=0.99,
            num_key=100000,
            time_to_run=y_run,
            time_to_warmup=y_warm,
            workload=workload,
            variant_slug=variant.slug,
            variant_label=variant.label,
        )
        yield "ycsb", args

    for workload, hcr_size in tpcc_workloads:
        if workload not in selected:
            continue
        for variant in VARIANTS:
            args = base_args(variant, hcr_size)
            args.update(
                query_type="mixed",
                neworder_remote_ratio=90,
                payment_remote_ratio=90,
                check_consistency=False,
                time_to_run=t_run,
                time_to_warmup=t_warm,
                workload=workload,
                variant_slug=variant.slug,
                variant_label=variant.label,
            )
            yield "tpcc", args


def run(
    repeat_count: int = 1,
    dry_run: bool = False,
    short: bool = False,
    workloads: set[str] | None = None,
    variants: set[str] | None = None,
) -> None:
    metadata = {"workload", "variant_slug", "variant_label"}
    for repeat in range(1, repeat_count + 1):
        for benchmark, args in configurations(short=short, workloads=workloads):
            if variants is not None and args["variant_slug"] not in variants:
                continue
            runner_args = {key: value for key, value in args.items() if key not in metadata}
            runner_args["log_dir"] = (
                f"{EXPERIMENT_LOG_DIR}/repeat-{repeat:03d}/{args['variant_slug']}"
            )
            print(
                f"[{repeat}/{repeat_count}] {benchmark} {args['workload']} "
                f"{args['variant_label']}"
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
        help="run the TPCC and YCSB 50R/50W cases for 10s/5s",
    )
    parser.add_argument(
        "--workload",
        action="append",
        choices=(*(name for name, _ in TPCC_WORKLOADS), *(name for name, _, _ in YCSB_WORKLOADS)),
        help="run only this workload; repeat the option to select multiple",
    )
    parser.add_argument(
        "--variant",
        action="append",
        choices=tuple(variant.slug for variant in VARIANTS),
        help="run only this variant; repeat the option to select multiple",
    )
    args = parser.parse_args()
    if args.repeat_count < 1:
        parser.error("--repeat-count must be positive")
    run(
        repeat_count=args.repeat_count,
        dry_run=args.dry_run,
        short=args.short,
        workloads=set(args.workload) if args.workload else None,
        variants=set(args.variant) if args.variant else None,
    )


if __name__ == "__main__":
    main()
