"""Run the end-to-end HCR-capacity experiment."""

import argparse
from itertools import product
from time import sleep

from scripts.runners.run_tpcc import run_tpcc
from scripts.runners.run_ycsb import run_ycsb
from scripts.runners.utilities import clear_cxl_memory, kill_exps


# Public experiment capacities are bytes.  The Pasha/Gradus runners still take
# record budgets, so ``base_args`` converts these values back to records.
HCR_CAPACITIES = (0, 1 * 1024 * 1024, 5 * 1024 * 1024, 10 * 1024 * 1024,
                  20 * 1024 * 1024, 30 * 1024 * 1024)
PROTOCOLS = {
    "Sundial": "Sundial",
    "MEGALON": "PashaLog",
    "Tigon": "TwoPLPasha",
    "Gradus": "hot_2pl-cold_2pl",
}
YCSB_WORKLOADS = (("ycsb_r100", 100), ("ycsb_r95", 95), ("ycsb_r50_w50", 50), ("ycsb_w100", 0))
EXPERIMENT_LOG_DIR = "results/logs/e2e_hcr_capacity"


def base_args(capacity: int, protocol: str) -> dict:
    record_capacity = capacity // 8
    return {
        "host_num": 8, "worker_num": 3, "partition_num": 24, "log_dir": EXPERIMENT_LOG_DIR,
        "log_path": "", "wal_group_commit_time": 0, "wal_group_commit_size": 0,
        "time_to_cooldown": 0, "cxl_worker_group_size": 1 if protocol == "Sundial" else 3,
        "cxl_trans_entry_size": 8192 if protocol == "Sundial" else 128, "cxl_trans_entry_num": 512,
        "hw_cc_budget": 1024 * 1024 * 40, "pasha_move_out_budget_mode": "records",
        "pasha_record_budget": record_capacity, "protocol": protocol,
        "gradus_hotset_sample_probability": 0.5, "gradus_hotset_window_ms": 5000,
        "gradus_hotset_heap_capacity": 1048576, "gradus_hotset_size": record_capacity,
        "gradus_hotset_sample_ring_capacity": 1048576, "gradus_hotset_sketch_width": 2097152,
        "gradus_hotset_sketch_depth": 8, "gradus_hotset_sample_decay_shift": 1,
        "gradus_hotset_reuse_difference_rate": 0.05, "gradus_promotion_sample_probability": 0.0,
        "gradus_promotion_local_memory_bytes": 0, "gradus_promotion_max_slots": 65536,
        "gradus_promotion_local_sketch_width": 2048, "gradus_promotion_local_sketch_depth": 4,
        "gradus_promotion_remote_sketch_width": 2048, "gradus_promotion_remote_sketch_depth": 4,
        "gradus_promotion_sketch_decay_interval_ms": 1000, "gradus_promotion_sketch_decay_shift": 1,
        "gradus_promotion_clock_scan_limit": 1024, "debug": False,
    }


def configurations(*, short: bool = False, workloads: set[str] | None = None,
                   protocols: set[str] | None = None):
    capacities = (HCR_CAPACITIES[0], HCR_CAPACITIES[-1]) if short else HCR_CAPACITIES
    selected_protocols = tuple(
        (label, protocol) for label, protocol in PROTOCOLS.items()
        if protocols is None or label in protocols
    )
    workloads = workloads or {"tpcc", *(name for name, _ in YCSB_WORKLOADS)}
    candidate_workloads = (("ycsb_r50_w50", 50),) if short else YCSB_WORKLOADS
    ycsb_workloads = tuple(item for item in candidate_workloads if item[0] in workloads)
    for capacity, (label, protocol), (workload, read_write_ratio) in product(capacities, selected_protocols, ycsb_workloads):
        if capacity == 0 and label in {"MEGALON", "Tigon"}:
            continue
        args = base_args(capacity, protocol)
        args.update(query_type="rmw", read_only_ratio=0, read_write_ratio=read_write_ratio,
                    cross_ratio=100, zipf_theta=0.99, num_key=100000,
                    time_to_run=10 if short else 60, time_to_warmup=5 if short else 50,
                    workload=workload, protocol_label=label,
                    hcr_capacity=capacity)
        yield "ycsb", args

    if "tpcc" not in workloads:
        return
    for capacity, (label, protocol) in product(capacities, selected_protocols):
        if capacity == 0 and label in {"MEGALON", "Tigon"}:
            continue
        args = base_args(capacity, protocol)
        args.update(query_type="mixed", neworder_remote_ratio=90, payment_remote_ratio=90,
                    check_consistency=False, time_to_run=10 if short else 40,
                    time_to_warmup=5 if short else 20,
                    workload="tpcc", protocol_label=label, hcr_capacity=capacity)
        yield "tpcc", args


def run(repeat_count: int = 1, dry_run: bool = False, short: bool = False,
        workloads: set[str] | None = None, protocols: set[str] | None = None) -> None:
    for repeat in range(1, repeat_count + 1):
        for benchmark, args in configurations(short=short, workloads=workloads, protocols=protocols):
            printable = {k: v for k, v in args.items() if k not in {"workload", "protocol_label", "hcr_capacity"}}
            capacity_mb = args["hcr_capacity"] // (1024 * 1024)
            print(f"[{repeat}/{repeat_count}] {benchmark} {args['protocol_label']} hcr={capacity_mb}MB")
            if dry_run:
                print(printable)
                continue
            kill_exps()
            clear_cxl_memory()
            sleep(3)
            runner = run_tpcc if benchmark == "tpcc" else run_ycsb
            runner(**printable)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repeat-count", type=int, default=1)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--short", action="store_true", help="use the reduced 10s/5s validation matrix")
    parser.add_argument("--workload", action="append", choices=("tpcc", *(name for name, _ in YCSB_WORKLOADS)),
                        help="run only this workload; repeat the option to select multiple")
    parser.add_argument("--protocol", action="append", choices=tuple(PROTOCOLS),
                        help="run only this protocol label; repeat to select multiple")
    args = parser.parse_args()
    if args.repeat_count < 1:
        parser.error("--repeat-count must be positive")
    run(args.repeat_count, args.dry_run, args.short,
        set(args.workload) if args.workload else None,
        set(args.protocol) if args.protocol else None)


if __name__ == "__main__":
    main()
