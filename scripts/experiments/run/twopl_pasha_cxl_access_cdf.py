"""Run the confirmed TwoPLPasha CXL tuple-access experiment."""
import argparse
import os
from pathlib import Path
from time import sleep

from scripts.experiments.run.pasha_hwcc_capacity import base_args
from scripts.runners.run_tpcc import run_tpcc
from scripts.runners.run_ycsb import run_ycsb
from scripts.runners.utilities import clear_cxl_memory, kill_exps

BUDGETS = (1, 5, 10, 20, 40, 80, 120, 160, 200)
ROOT = Path("results/cxl_tuple_access")


def run(workloads, budgets, dry_run=False):
    for workload in workloads:
        for budget in budgets:
            label = "ycsb_z099" if workload == "ycsb" else "tpcc"
            out = ROOT / label / f"budget_{budget}mib"
            args = base_args(budget, "TwoPLPasha", f"results/logs/cxl_tuple_access/{label}/budget_{budget}mib")
            if workload == "ycsb":
                args.update(query_type="rmw", read_only_ratio=0, read_write_ratio=50,
                            cross_ratio=100, zipf_theta=0.99, num_key=100000, workload="ycsb_z099")
            else:
                args.update(query_type="mixed", neworder_remote_ratio=90, payment_remote_ratio=90,
                            check_consistency=False, time_to_run=40, time_to_warmup=20, workload="tpcc")
            printable = {k: v for k, v in args.items()
                         if k not in {"workload", "protocol_label", "hwcc_capacity_mib"}}
            print(f"{label} hw_cc_budget={budget} MiB")
            if dry_run:
                print(printable); continue
            kill_exps(); clear_cxl_memory(); sleep(3)
            os.environ["TWO_PL_PASHA_ACCESS_STATS_DIR"] = str(out)
            if workload == "ycsb":
                run_ycsb(**printable)
            else:
                run_tpcc(**printable)
            os.environ.pop("TWO_PL_PASHA_ACCESS_STATS_DIR", None)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--workload", choices=("ycsb", "tpcc"), action="append")
    p.add_argument("--budget", type=int, action="append", choices=BUDGETS)
    p.add_argument("--dry-run", action="store_true")
    a = p.parse_args()
    run(a.workload or ["ycsb", "tpcc"], a.budget or list(BUDGETS), a.dry_run)


if __name__ == "__main__":
    main()
