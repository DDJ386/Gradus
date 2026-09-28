"""Run the 1-to-8-host system-scalability experiment."""

import argparse
from dataclasses import dataclass
from itertools import product
from time import sleep

from scripts.runners.run_tpcc import run_tpcc
from scripts.runners.run_ycsb import run_ycsb
from scripts.runners.utilities import clear_cxl_memory, kill_exps


EXPERIMENT_LOG_DIR = "results/logs/system_scalability"
HOST_COUNTS = (1, 2, 4, 8)
WORKLOADS = ("tpcc", "ycsb_r50_w50", "ycsb_r95")
HCR_CAPACITY_BYTES = 10 * 1024 * 1024
HCR_RECORD_BYTES = 8
HCR_RECORDS = HCR_CAPACITY_BYTES // HCR_RECORD_BYTES


@dataclass(frozen=True)
class Protocol:
    label: str
    value: str
    worker_group_size: int


PROTOCOLS = (
    Protocol("Gradus", "hot_2pl-cold_2pl", 3),
    Protocol("MEGALON", "PashaLog", 3),
    Protocol("Tigon", "TwoPLPasha", 3),
    Protocol("Sundial", "Sundial", 1),
)


def base_args(host_count: int, protocol: Protocol) -> dict:
    return {
        "host_num": host_count,
        "worker_num": 3,
        "partition_num": 3 * host_count,
        "log_path": "",
        "wal_group_commit_time": 0,
        "wal_group_commit_size": 0,
        "time_to_cooldown": 0,
        "cxl_worker_group_size": protocol.worker_group_size,
        "cxl_trans_entry_size": 8192 if protocol.value == "Sundial" else 128,
        "cxl_trans_entry_num": 512,
        "hw_cc_budget": 40 * 1024 * 1024,
        "pasha_move_out_budget_mode": "records",
        "pasha_record_budget": HCR_RECORDS,
        "protocol": protocol.value,
        "gradus_hotset_sample_probability": 0.5,
        "gradus_hotset_window_ms": 5000,
        "gradus_hotset_heap_capacity": 1_048_576,
        "gradus_hotset_size": HCR_RECORDS,
        "gradus_hotset_sample_ring_capacity": 1_048_576,
        "gradus_hotset_sketch_width": 2_097_152,
        "gradus_hotset_sketch_depth": 8,
        "gradus_hotset_sample_decay_shift": 1,
        "gradus_hotset_reuse_difference_rate": 0.05,
        "gradus_promotion_sample_probability": 0.0,
        "gradus_promotion_local_memory_bytes": 0,
        "gradus_promotion_max_slots": 65_536,
        "gradus_promotion_local_sketch_width": 2048,
        "gradus_promotion_local_sketch_depth": 4,
        "gradus_promotion_remote_sketch_width": 2048,
        "gradus_promotion_remote_sketch_depth": 4,
        "gradus_promotion_sketch_decay_interval_ms": 1000,
        "gradus_promotion_sketch_decay_shift": 1,
        "gradus_promotion_clock_scan_limit": 1024,
        "debug": False,
    }


def configurations(
    *,
    short: bool = False,
    host_counts: set[int] | None = None,
    workloads: set[str] | None = None,
    protocols: set[str] | None = None,
):
    candidate_hosts = (HOST_COUNTS[0], HOST_COUNTS[-1]) if short else HOST_COUNTS
    selected_hosts = tuple(value for value in candidate_hosts if host_counts is None or value in host_counts)
    selected_workloads = tuple(value for value in WORKLOADS if workloads is None or value in workloads)
    selected_protocols = tuple(value for value in PROTOCOLS if protocols is None or value.label in protocols)

    for host_count, protocol, workload in product(selected_hosts, selected_protocols, selected_workloads):
        args = base_args(host_count, protocol)
        args.update(
            workload=workload,
            protocol_label=protocol.label,
            time_to_run=10 if short else (40 if workload == "tpcc" else 60),
            time_to_warmup=5 if short else (20 if workload == "tpcc" else 50),
        )
        if workload == "tpcc":
            args.update(
                query_type="mixed",
                neworder_remote_ratio=90,
                payment_remote_ratio=90,
                check_consistency=False,
            )
            yield "tpcc", args
        else:
            args.update(
                query_type="rmw",
                read_only_ratio=0,
                read_write_ratio=50 if workload == "ycsb_r50_w50" else 95,
                cross_ratio=100,
                zipf_theta=0.99,
                num_key=100_000,
            )
            yield "ycsb", args


def run(
    repeat_count: int = 1,
    dry_run: bool = False,
    short: bool = False,
    host_counts: set[int] | None = None,
    workloads: set[str] | None = None,
    protocols: set[str] | None = None,
) -> None:
    metadata = {"workload", "protocol_label"}
    for repeat in range(1, repeat_count + 1):
        for benchmark, args in configurations(
            short=short,
            host_counts=host_counts,
            workloads=workloads,
            protocols=protocols,
        ):
            runner_args = {key: value for key, value in args.items() if key not in metadata}
            runner_args["log_dir"] = f"{EXPERIMENT_LOG_DIR}/repeat-{repeat:03d}"
            print(
                f"[{repeat}/{repeat_count}] {args['workload']} {args['protocol_label']} "
                f"hosts={args['host_num']} total_workers={args['host_num'] * args['worker_num']}"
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
    parser.add_argument("--short", action="store_true", help="run only the 1-host and 8-host points for 10s/5s")
    parser.add_argument("--host-count", action="append", type=int, choices=HOST_COUNTS)
    parser.add_argument("--workload", action="append", choices=WORKLOADS)
    parser.add_argument("--protocol", action="append", choices=tuple(value.label for value in PROTOCOLS))
    args = parser.parse_args()
    if args.repeat_count < 1:
        parser.error("--repeat-count must be positive")
    run(
        repeat_count=args.repeat_count,
        dry_run=args.dry_run,
        short=args.short,
        host_counts=set(args.host_count) if args.host_count else None,
        workloads=set(args.workload) if args.workload else None,
        protocols=set(args.protocol) if args.protocol else None,
    )


if __name__ == "__main__":
    main()
