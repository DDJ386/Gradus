"""Run the end-to-end working-set-size experiment."""

import argparse
from itertools import product
from time import sleep

from scripts.runners.run_tpcc import run_tpcc
from scripts.runners.run_ycsb import run_ycsb
from scripts.runners.utilities import clear_cxl_memory, kill_exps

WORKING_SET_CAPACITY = 2097152
EXPERIMENT_LOG_DIR = "results/logs/e2e_working_set"
TPCC_PARTITIONS = (24, 48, 72, 96)
YCSB_KEYS = (50000, 100000, 200000, 400000, 600000)
PROTOCOLS = (("Sundial", "Sundial"), ("Tigon", "TwoPLPasha"), ("Gradus", "hot_2pl-cold_2pl"))
YCSB_WORKLOADS = (("ycsb_r100", 100), ("ycsb_r95", 95), ("ycsb_r50_w50", 50), ("ycsb_w100", 0))


def base_args(protocol: str) -> dict:
    return {
        "host_num": 8, "worker_num": 3, "log_dir": EXPERIMENT_LOG_DIR, "log_path": "", "wal_group_commit_time": 0,
        "wal_group_commit_size": 0, "time_to_cooldown": 0,
        "cxl_worker_group_size": 1 if protocol == "Sundial" else 3,
        "cxl_trans_entry_size": 8192, "cxl_trans_entry_num": 512, "hw_cc_budget": 1024 * 1024 * 40,
        "pasha_move_out_budget_mode": "records", "pasha_record_budget": WORKING_SET_CAPACITY,
        "protocol": protocol, "gradus_hotset_sample_probability": 0.5, "gradus_hotset_window_ms": 5000,
        "gradus_hotset_heap_capacity": 1048576, "gradus_hotset_size": WORKING_SET_CAPACITY,
        "gradus_hotset_sample_ring_capacity": 1048576, "gradus_hotset_sketch_width": 2097152,
        "gradus_hotset_sketch_depth": 8, "gradus_hotset_sample_decay_shift": 1,
        "gradus_hotset_reuse_difference_rate": 0.05, "gradus_promotion_sample_probability": 0.0,
        "gradus_promotion_local_memory_bytes": 0, "gradus_promotion_max_slots": 65536,
        "gradus_promotion_local_sketch_width": 2048, "gradus_promotion_local_sketch_depth": 4,
        "gradus_promotion_remote_sketch_width": 2048, "gradus_promotion_remote_sketch_depth": 4,
        "gradus_promotion_sketch_decay_interval_ms": 1000, "gradus_promotion_sketch_decay_shift": 1,
        "gradus_promotion_clock_scan_limit": 1024, "debug": False,
    }


def configurations(*, short: bool = False, workloads: set[str] | None = None):
    selected = workloads or {"tpcc", *(name for name, _ in YCSB_WORKLOADS)}
    y_run, y_warm = (10, 5) if short else (60, 30)
    t_run, t_warm = (10, 5) if short else (40, 20)
    y_keys = (50000, 600000) if short else YCSB_KEYS
    y_workloads = (("ycsb_r50_w50", 50),) if short else YCSB_WORKLOADS
    tpcc_partitions = (24, 96) if short else TPCC_PARTITIONS
    for key, (label, protocol), (workload, rw) in product(y_keys, PROTOCOLS, y_workloads):
        if workload not in selected:
            continue
        args = base_args(protocol)
        args.update(partition_num=24, query_type="rmw", read_only_ratio=0, read_write_ratio=rw,
                    cross_ratio=100, zipf_theta=0.99, num_key=key, time_to_run=y_run,
                    time_to_warmup=y_warm, workload=workload, protocol_label=label, working_set_size=key)
        yield "ycsb", args
    if "tpcc" in selected:
        for partitions, (label, protocol) in product(tpcc_partitions, PROTOCOLS):
            args = base_args(protocol)
            args.update(partition_num=partitions, query_type="mixed", neworder_remote_ratio=90,
                        payment_remote_ratio=90, check_consistency=False, time_to_run=t_run,
                        time_to_warmup=t_warm, workload="tpcc", protocol_label=label,
                        working_set_size=partitions)
            yield "tpcc", args


def run(repeat_count=1, short=False, workloads=None, dry_run=False):
    for repeat in range(1, repeat_count + 1):
        for benchmark, args in configurations(short=short, workloads=workloads):
            printable = {k: v for k, v in args.items() if k not in {"workload", "protocol_label", "working_set_size"}}
            print(f"[{repeat}/{repeat_count}] {benchmark} {args['protocol_label']} ws={args['working_set_size']}")
            if dry_run:
                continue
            kill_exps(); clear_cxl_memory(); sleep(3)
            (run_tpcc if benchmark == "tpcc" else run_ycsb)(**printable)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repeat-count", type=int, default=1)
    parser.add_argument("--short", action="store_true", help="use 10s run and 5s warmup")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--workload", action="append", choices=("tpcc", *(name for name, _ in YCSB_WORKLOADS)))
    args = parser.parse_args()
    if args.repeat_count < 1:
        parser.error("--repeat-count must be positive")
    run(args.repeat_count, args.short, set(args.workload) if args.workload else None, args.dry_run)


if __name__ == "__main__":
    main()
