"""Run the workload-characteristics sensitivity experiment."""

import argparse
from dataclasses import dataclass
from itertools import product
from time import sleep

from scripts.runners.run_tpcc import run_tpcc
from scripts.runners.run_ycsb import run_ycsb
from scripts.runners.utilities import clear_cxl_memory, kill_exps


EXPERIMENT_LOG_DIR = "results/logs/workload_sensitivity"
YCSB_ZIPF_THETAS = (0.5, 0.7, 0.9, 0.99)
TPCC_REMOTE_RATIOS = ((0, 0), (1, 15), (10, 30), (30, 45), (50, 60), (70, 75), (90, 90))
WORKLOADS = ("ycsb", "tpcc")
HCR_CAPACITY_BYTES = 16 * 1024 * 1024
HCR_RECORDS = HCR_CAPACITY_BYTES // 8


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


def base_args(protocol: Protocol) -> dict:
    return {
        "host_num": 8,
        "worker_num": 3,
        "partition_num": 24,
        "log_path": "",
        "wal_group_commit_time": 0,
        "wal_group_commit_size": 0,
        "time_to_cooldown": 0,
        "cxl_worker_group_size": protocol.worker_group_size,
        "cxl_trans_entry_size": 8192 if protocol.value == "Sundial" else 128,
        "cxl_trans_entry_num": 512,
        "hw_cc_budget": HCR_CAPACITY_BYTES,
        "pasha_move_out_budget_mode": "bytes",
        "pasha_record_budget": 1,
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
    workloads: set[str] | None = None,
    protocols: set[str] | None = None,
    zipf_thetas: set[float] | None = None,
    tpcc_ratios: set[tuple[int, int]] | None = None,
):
    selected_workloads = workloads or set(WORKLOADS)
    selected_protocols = tuple(value for value in PROTOCOLS if protocols is None or value.label in protocols)
    zipfs = (YCSB_ZIPF_THETAS[0], YCSB_ZIPF_THETAS[-1]) if short else YCSB_ZIPF_THETAS
    ratios = (TPCC_REMOTE_RATIOS[0], TPCC_REMOTE_RATIOS[-1]) if short else TPCC_REMOTE_RATIOS
    if zipf_thetas is not None:
        zipfs = tuple(value for value in zipfs if value in zipf_thetas)
    if tpcc_ratios is not None:
        ratios = tuple(value for value in ratios if value in tpcc_ratios)

    if "ycsb" in selected_workloads:
        for zipf_theta, protocol in product(zipfs, selected_protocols):
            args = base_args(protocol)
            args.update(
                query_type="rmw",
                read_only_ratio=0,
                read_write_ratio=50,
                cross_ratio=100,
                zipf_theta=zipf_theta,
                num_key=100_000,
                time_to_run=10 if short else 60,
                time_to_warmup=5 if short else 50,
                workload="ycsb",
                protocol_label=protocol.label,
                characteristic=zipf_theta,
            )
            yield "ycsb", args

    if "tpcc" in selected_workloads:
        for (neworder_ratio, payment_ratio), protocol in product(ratios, selected_protocols):
            args = base_args(protocol)
            args.update(
                query_type="mixed",
                neworder_remote_ratio=neworder_ratio,
                payment_remote_ratio=payment_ratio,
                check_consistency=False,
                time_to_run=10 if short else 40,
                time_to_warmup=5 if short else 20,
                workload="tpcc",
                protocol_label=protocol.label,
                characteristic=f"{neworder_ratio}/{payment_ratio}",
            )
            yield "tpcc", args


def run(
    repeat_count: int = 1,
    dry_run: bool = False,
    short: bool = False,
    workloads: set[str] | None = None,
    protocols: set[str] | None = None,
    zipf_thetas: set[float] | None = None,
    tpcc_ratios: set[tuple[int, int]] | None = None,
) -> None:
    metadata = {"workload", "protocol_label", "characteristic"}
    for repeat in range(1, repeat_count + 1):
        for benchmark, args in configurations(
            short=short,
            workloads=workloads,
            protocols=protocols,
            zipf_thetas=zipf_thetas,
            tpcc_ratios=tpcc_ratios,
        ):
            runner_args = {key: value for key, value in args.items() if key not in metadata}
            runner_args["log_dir"] = f"{EXPERIMENT_LOG_DIR}/repeat-{repeat:03d}"
            print(
                f"[{repeat}/{repeat_count}] {benchmark} {args['protocol_label']} "
                f"characteristic={args['characteristic']}"
            )
            if dry_run:
                print(runner_args)
                continue
            kill_exps()
            clear_cxl_memory()
            sleep(3)
            (run_tpcc if benchmark == "tpcc" else run_ycsb)(**runner_args)


def parse_tpcc_ratio(value: str) -> tuple[int, int]:
    try:
        neworder, payment = (int(part) for part in value.split(",", maxsplit=1))
    except (ValueError, TypeError):
        raise argparse.ArgumentTypeError("TPC-C ratio must have the form NEWORDER,PAYMENT") from None
    ratio = (neworder, payment)
    if ratio not in TPCC_REMOTE_RATIOS:
        choices = ", ".join(f"{n},{p}" for n, p in TPCC_REMOTE_RATIOS)
        raise argparse.ArgumentTypeError(f"TPC-C ratio must be one of: {choices}")
    return ratio


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repeat-count", type=int, default=1)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--short", action="store_true", help="run only both endpoint settings for 10s/5s")
    parser.add_argument("--workload", action="append", choices=WORKLOADS)
    parser.add_argument("--protocol", action="append", choices=tuple(value.label for value in PROTOCOLS))
    parser.add_argument("--zipf", action="append", type=float, choices=YCSB_ZIPF_THETAS)
    parser.add_argument("--tpcc-ratio", action="append", type=parse_tpcc_ratio, metavar="NEWORDER,PAYMENT")
    args = parser.parse_args()
    if args.repeat_count < 1:
        parser.error("--repeat-count must be positive")
    run(
        repeat_count=args.repeat_count,
        dry_run=args.dry_run,
        short=args.short,
        workloads=set(args.workload) if args.workload else None,
        protocols=set(args.protocol) if args.protocol else None,
        zipf_thetas=set(args.zipf) if args.zipf else None,
        tpcc_ratios=set(args.tpcc_ratio) if args.tpcc_ratio else None,
    )


if __name__ == "__main__":
    main()
