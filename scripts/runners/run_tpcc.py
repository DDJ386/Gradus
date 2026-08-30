import sys

from ..common import make_tpcc_logfile_name_template
from .utilities import launch_processes


def run_tpcc(
    host_num: int,
    worker_num: int,
    partition_num: int,
    log_path: str,
    wal_group_commit_time: int,
    wal_group_commit_size: int,
    time_to_run: int,
    time_to_warmup: int,
    time_to_cooldown: int,
    cxl_worker_group_size: int,
    cxl_trans_entry_size: int,
    cxl_trans_entry_num: int,
    protocol: str,
    query_type: str,
    neworder_remote_ratio: int,
    payment_remote_ratio: int,
    check_consistency: bool,
    hw_cc_budget: int,
    pasha_move_out_budget_mode: str,
    pasha_record_budget: int,
    gradus_hotset_sample_probability: float,
    gradus_hotset_window_ms: int,
    gradus_hotset_heap_capacity: int,
    gradus_hotset_size: int,
    gradus_hotset_sample_ring_capacity: int,
    gradus_hotset_sketch_width: int,
    gradus_hotset_sketch_depth: int,
    gradus_hotset_sample_decay_shift: int,
    gradus_hotset_reuse_difference_rate: float,
    debug: bool = False,
    extra_args: list[str] | None = None,
    *,
    gradus_promotion_sample_probability: float = 0.0,
    gradus_promotion_local_memory_bytes: int = 0,
    gradus_promotion_max_slots: int = 65536,
    gradus_promotion_local_sketch_width: int = 2048,
    gradus_promotion_local_sketch_depth: int = 4,
    gradus_promotion_remote_sketch_width: int = 2048,
    gradus_promotion_remote_sketch_depth: int = 4,
    gradus_promotion_sketch_decay_interval_ms: int = 1000,
    gradus_promotion_sketch_decay_shift: int = 1,
    gradus_promotion_clock_scan_limit: int = 16,
    log_dir: str = "results/logs/tpcc/",
):
    cmd = [
        "./build/bench_tpcc",
        "--logtostderr=1",
        f"--host_num={host_num}",
        f"--partition_num={partition_num}",
        f"--threads={worker_num}",
        f"--log_path={log_path}",
        f"--wal_group_commit_time={wal_group_commit_time}",
        f"--wal_group_commit_size={wal_group_commit_size}",
        f"--time_to_run={time_to_run}",
        f"--time_to_warmup={time_to_warmup}",
        f"--time_to_cooldown={time_to_cooldown}",
        f"--cxl_worker_group_size={cxl_worker_group_size}",
        f"--cxl_trans_entry_size={cxl_trans_entry_size}",
        f"--cxl_trans_entry_num={cxl_trans_entry_num}",
        f"--hw_cc_budget={hw_cc_budget}",
        f"--pasha_move_out_budget_mode={pasha_move_out_budget_mode}",
        f"--pasha_record_budget={pasha_record_budget}",
        f"--protocol={protocol}",
        f"--query={query_type}",
        f"--check_consistency={check_consistency}",
        f"--neworder_dist={neworder_remote_ratio}",
        f"--payment_dist={payment_remote_ratio}",
        f"--gradus_hotset_sample_probability={gradus_hotset_sample_probability}",
        f"--gradus_hotset_window_ms={gradus_hotset_window_ms}",
        f"--gradus_hotset_heap_capacity={gradus_hotset_heap_capacity}",
        f"--gradus_hotset_size={gradus_hotset_size}",
        f"--gradus_hotset_sample_ring_capacity={gradus_hotset_sample_ring_capacity}",
        f"--gradus_hotset_sketch_width={gradus_hotset_sketch_width}",
        f"--gradus_hotset_sketch_depth={gradus_hotset_sketch_depth}",
        f"--gradus_hotset_sample_decay_shift={gradus_hotset_sample_decay_shift}",
        f"--gradus_hotset_reuse_difference_rate={gradus_hotset_reuse_difference_rate}",
        f"--gradus_promotion_sample_probability={gradus_promotion_sample_probability}",
        f"--gradus_promotion_local_memory_bytes={gradus_promotion_local_memory_bytes}",
        f"--gradus_promotion_max_slots={gradus_promotion_max_slots}",
        f"--gradus_promotion_local_sketch_width={gradus_promotion_local_sketch_width}",
        f"--gradus_promotion_local_sketch_depth={gradus_promotion_local_sketch_depth}",
        f"--gradus_promotion_remote_sketch_width={gradus_promotion_remote_sketch_width}",
        f"--gradus_promotion_remote_sketch_depth={gradus_promotion_remote_sketch_depth}",
        f"--gradus_promotion_sketch_decay_interval_ms={gradus_promotion_sketch_decay_interval_ms}",
        f"--gradus_promotion_sketch_decay_shift={gradus_promotion_sketch_decay_shift}",
        f"--gradus_promotion_clock_scan_limit={gradus_promotion_clock_scan_limit}",
    ]
    cmd.extend(extra_args or [])
    print("Running tpcc...")

    logfile_dir = log_dir if log_dir.endswith("/") else f"{log_dir}/"

    logfile_name = make_tpcc_logfile_name_template(
        protocol=protocol,
        host_num=host_num,
        partition_num=partition_num,
        worker_num=worker_num,
        query_type=query_type,
        neworder_remote_ratio=neworder_remote_ratio,
        payment_remote_ratio=payment_remote_ratio,
        gradus_hotset_sample_probability=gradus_hotset_sample_probability,
        gradus_hotset_window_ms=gradus_hotset_window_ms,
        gradus_hotset_heap_capacity=gradus_hotset_heap_capacity,
        gradus_hotset_size=gradus_hotset_size,
        gradus_hotset_sketch_width=gradus_hotset_sketch_width,
        gradus_hotset_sketch_depth=gradus_hotset_sketch_depth,
        gradus_hotset_sample_decay_shift=gradus_hotset_sample_decay_shift,
        gradus_promotion_sample_probability=gradus_promotion_sample_probability,
        gradus_promotion_local_memory_bytes=gradus_promotion_local_memory_bytes,
        gradus_promotion_max_slots=gradus_promotion_max_slots,
        gradus_promotion_local_sketch_width=gradus_promotion_local_sketch_width,
        gradus_promotion_local_sketch_depth=gradus_promotion_local_sketch_depth,
        gradus_promotion_remote_sketch_width=gradus_promotion_remote_sketch_width,
        gradus_promotion_remote_sketch_depth=gradus_promotion_remote_sketch_depth,
        gradus_promotion_sketch_decay_interval_ms=gradus_promotion_sketch_decay_interval_ms,
        gradus_promotion_sketch_decay_shift=gradus_promotion_sketch_decay_shift,
        gradus_promotion_clock_scan_limit=gradus_promotion_clock_scan_limit,
    )

    launch_processes(
        cmd,
        host_num,
        logfile_dir,
        logfile_name,
        time_to_run,
        extra_timeout= time_to_run + 60,
        debug=debug,
        worker_num=worker_num,
    )


if __name__ == "__main__":
    import sys
    import argparse
    from .utilities import kill_exps, clear_cxl_memory

    passthrough_args = []
    if "--" in sys.argv:
        idx = sys.argv.index("--")
        passthrough_args = sys.argv[idx + 1 :]
        sys.argv = sys.argv[:idx]
    parser = argparse.ArgumentParser()
    parser.add_argument("--debug", action="store_true")
    args = parser.parse_args()
    debug: bool = args.debug

    kill_exps()
    clear_cxl_memory()
    run_tpcc(
        host_num=4,
        worker_num=4,
        partition_num=16,
        log_path="",
        wal_group_commit_time=0,
        wal_group_commit_size=0,
        time_to_run=10,
        time_to_warmup=3,
        time_to_cooldown=0,
        cxl_worker_group_size=1,
        cxl_trans_entry_size=2048,
        cxl_trans_entry_num=8192,
        hw_cc_budget=1024 * 1024 * 400,
        pasha_move_out_budget_mode="bytes",
        pasha_record_budget=4096,
        protocol="hot_occ-cold_occ",
        query_type="mixed",
        check_consistency=False,
        neworder_remote_ratio=0,
        payment_remote_ratio=0,
        gradus_hotset_sample_probability=0.1,
        gradus_hotset_window_ms=1000,
        gradus_hotset_heap_capacity=1024,
        gradus_hotset_size=4096,
        gradus_hotset_sample_ring_capacity=1024,
        gradus_hotset_sketch_width=2048,
        gradus_hotset_sketch_depth=4,
        gradus_hotset_sample_decay_shift = 1,
        gradus_hotset_reuse_difference_rate=0.05,
        debug=debug,
        extra_args=passthrough_args,
    )
    kill_exps()
    clear_cxl_memory()
    run_tpcc(
        host_num=4,
        worker_num=4,
        partition_num=16,
        log_path="",
        wal_group_commit_time=0,
        wal_group_commit_size=0,
        time_to_run=10,
        time_to_warmup=3,
        time_to_cooldown=0,
        cxl_worker_group_size=1,
        cxl_trans_entry_size=2048,
        cxl_trans_entry_num=8192,
        hw_cc_budget=1024 * 1024 * 400,
        pasha_move_out_budget_mode="bytes",
        pasha_record_budget=4096,
        protocol="hot_occ-cold_occ",
        query_type="mixed",
        check_consistency=False,
        neworder_remote_ratio=0,
        payment_remote_ratio=0,
        gradus_hotset_sample_probability=0.0,
        gradus_hotset_window_ms=1000,
        gradus_hotset_heap_capacity=1024,
        gradus_hotset_size=4096,
        gradus_hotset_sample_ring_capacity=1024,
        gradus_hotset_sketch_width=2048,
        gradus_hotset_sketch_depth=4,
        gradus_hotset_sample_decay_shift=1,
        gradus_hotset_reuse_difference_rate=0.05,
        debug=debug,
        extra_args=passthrough_args,
    )
