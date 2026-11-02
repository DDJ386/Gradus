"""Run the Tigon versus Tigon+ working-set-size experiment."""

import argparse
from itertools import product
from time import sleep

from scripts.experiments.run.pasha_hwcc_capacity import base_args
from scripts.runners.run_tpcc import run_tpcc
from scripts.runners.run_ycsb import run_ycsb
from scripts.runners.utilities import clear_cxl_memory, kill_exps

EXPERIMENT_LOG_DIR = "results/logs/pasha_working_set"
HWCC_CAPACITY_MIB = 40
TPCC_PARTITIONS = (24, 48, 72, 96)
YCSB_KEYS = (50000, 100000, 200000, 400000, 600000)
PROTOCOLS = (("Tigon", "TwoPLPasha"), ("Tigon+", "PashaLog"))
YCSB_WORKLOADS = (("ycsb_r100", 100), ("ycsb_r95", 95), ("ycsb_r50_w50", 50), ("ycsb_w100", 0))


def configurations(*, short=False, workloads=None):
    selected = workloads or {"tpcc", *(name for name, _ in YCSB_WORKLOADS)}
    keys = (50000, 600000) if short else YCSB_KEYS
    y_workloads = (("ycsb_r50_w50", 50),) if short else YCSB_WORKLOADS
    tpcc_partitions = (24, 96) if short else TPCC_PARTITIONS
    for key, (label, protocol), (workload, rw) in product(keys, PROTOCOLS, y_workloads):
        if workload not in selected:
            continue
        args = base_args(HWCC_CAPACITY_MIB, protocol, f"{EXPERIMENT_LOG_DIR}/hwcc_{HWCC_CAPACITY_MIB}mib")
        args.update(query_type="rmw", read_only_ratio=0, read_write_ratio=rw, cross_ratio=100,
                    zipf_theta=0.99, num_key=key, time_to_run=10 if short else 60,
                    time_to_warmup=5 if short else 50, workload=workload,
                    protocol_label=label, working_set_size=key)
        yield "ycsb", args
    if "tpcc" in selected:
        for partitions, (label, protocol) in product(tpcc_partitions, PROTOCOLS):
            args = base_args(HWCC_CAPACITY_MIB, protocol, f"{EXPERIMENT_LOG_DIR}/hwcc_{HWCC_CAPACITY_MIB}mib")
            args.update(partition_num=partitions, query_type="mixed", neworder_remote_ratio=90,
                        payment_remote_ratio=90, check_consistency=False, time_to_run=10 if short else 40,
                        time_to_warmup=5 if short else 20, workload="tpcc", protocol_label=label,
                        working_set_size=partitions)
            yield "tpcc", args


def run(repeat_count=1, short=False, workloads=None, dry_run=False):
    for repeat in range(1, repeat_count + 1):
        for benchmark, args in configurations(short=short, workloads=workloads):
            printable = {k: v for k, v in args.items() if k not in {"workload", "protocol_label", "working_set_size"}}
            if repeat_count > 1:
                printable["log_dir"] = f"{printable['log_dir']}/repeat-{repeat:03d}"
            print(f"[{repeat}/{repeat_count}] {benchmark} {args['protocol_label']} ws={args['working_set_size']}")
            if dry_run:
                continue
            kill_exps(); clear_cxl_memory(); sleep(3)
            (run_tpcc if benchmark == "tpcc" else run_ycsb)(**printable)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repeat-count", type=int, default=1)
    parser.add_argument("--short", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--workload", action="append", choices=("tpcc", *(name for name, _ in YCSB_WORKLOADS)))
    args = parser.parse_args()
    if args.repeat_count < 1:
        parser.error("--repeat-count must be positive")
    run(args.repeat_count, args.short, set(args.workload) if args.workload else None, args.dry_run)


if __name__ == "__main__":
    main()
