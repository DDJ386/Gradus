"""Run the Pasha versus PashaLog HWcc-capacity experiment."""

import argparse
from itertools import product
from pathlib import Path
from time import sleep

from scripts.runners.run_tpcc import run_tpcc
from scripts.runners.run_ycsb import run_ycsb
from scripts.runners.utilities import clear_cxl_memory, kill_exps

CAPACITY_MIB = (1, 5, 10, 20, 40, 80, 120, 160, 200)
PROTOCOLS = (("Pasha", "TwoPLPasha"), ("PashaLog", "PashaLog"))
YCSB_WORKLOADS = (("ycsb_z099_r95", 0.99, 95),)
EXPERIMENT_LOG_DIR = "results/logs/pasha_hwcc_capacity"


def base_args(capacity_mib: int, protocol: str, log_dir: str) -> dict:
    return {
        "host_num": 8, "worker_num": 3, "partition_num": 24, "log_dir": log_dir,
        "log_path": "", "wal_group_commit_time": 0, "wal_group_commit_size": 0,
        "time_to_run": 60, "time_to_warmup": 50, "time_to_cooldown": 0,
        "cxl_worker_group_size": 1, "cxl_trans_entry_size": 128, "cxl_trans_entry_num": 512,
        "hw_cc_budget": capacity_mib * 1024 * 1024,
        "pasha_move_out_budget_mode": "bytes", "pasha_record_budget": 1,
        "protocol": protocol, "gradus_hotset_sample_probability": 0.0,
        "gradus_hotset_window_ms": 5000, "gradus_hotset_heap_capacity": 1024,
        "gradus_hotset_size": 1024, "gradus_hotset_sample_ring_capacity": 1048576,
        "gradus_hotset_sketch_width": 2048, "gradus_hotset_sketch_depth": 4,
        "gradus_hotset_sample_decay_shift": 1, "gradus_hotset_reuse_difference_rate": 0.05,
        "debug": False,
    }


def configurations(*, short: bool = False, workloads: set[str] | None = None,
                   capacity_filter: set[int] | None = None):
    capacities = (CAPACITY_MIB[0], CAPACITY_MIB[-1]) if short else CAPACITY_MIB
    if capacity_filter is not None:
        capacities = tuple(capacity for capacity in capacities if capacity in capacity_filter)
    workloads = workloads or {"tpcc", *(workload for workload, _, _ in YCSB_WORKLOADS)}
    for capacity_mib, (label, protocol), (workload, zipf, read_write_ratio) in product(
            capacities, PROTOCOLS, YCSB_WORKLOADS):
        if workload not in workloads:
            continue
        args = base_args(capacity_mib, protocol, f"{EXPERIMENT_LOG_DIR}/hwcc_{capacity_mib}mib")
        args.update(query_type="rmw", read_only_ratio=0, read_write_ratio=read_write_ratio, cross_ratio=100,
                    zipf_theta=zipf, num_key=100000, workload=workload,
                    protocol_label=label, hwcc_capacity_mib=capacity_mib)
        yield "ycsb", args
    if "tpcc" in workloads:
        for capacity_mib, (label, protocol) in product(capacities, PROTOCOLS):
            args = base_args(capacity_mib, protocol, f"{EXPERIMENT_LOG_DIR}/hwcc_{capacity_mib}mib")
            args.update(query_type="mixed", neworder_remote_ratio=90, payment_remote_ratio=90,
                        check_consistency=False, time_to_run=40, time_to_warmup=20,
                        workload="tpcc", protocol_label=label, hwcc_capacity_mib=capacity_mib)
            yield "tpcc", args


def run(repeat_count: int = 1, dry_run: bool = False, short: bool = False,
        workloads: set[str] | None = None, capacities: set[int] | None = None) -> None:
    for repeat in range(1, repeat_count + 1):
        for benchmark, args in configurations(short=short, workloads=workloads,
                                               capacity_filter=capacities):
            printable = {k: v for k, v in args.items() if k not in {"workload", "protocol_label", "hwcc_capacity_mib"}}
            if repeat_count > 1:
                printable["log_dir"] = f"{printable['log_dir']}/repeat-{repeat:03d}"
            print(f"[{repeat}/{repeat_count}] {benchmark} {args['protocol_label']} hwcc={args['hwcc_capacity_mib']} MiB")
            if dry_run:
                print(printable)
                continue
            kill_exps(); clear_cxl_memory(); sleep(3)
            (run_tpcc if benchmark == "tpcc" else run_ycsb)(**printable)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repeat-count", type=int, default=1)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--short", action="store_true")
    parser.add_argument("--workload", action="append", choices=("tpcc", "ycsb_z099_r95"))
    parser.add_argument("--capacity", action="append", type=int, choices=CAPACITY_MIB,
                        help="run only this HWcc capacity in MiB; repeat to select multiple")
    args = parser.parse_args()
    if args.repeat_count < 1:
        parser.error("--repeat-count must be positive")
    run(args.repeat_count, args.dry_run, args.short,
        set(args.workload) if args.workload else None,
        set(args.capacity) if args.capacity else None)


if __name__ == "__main__":
    main()
