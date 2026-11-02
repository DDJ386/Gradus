from itertools import product
from time import sleep
from typing import Iterable
from .runners.run_tpcc import run_tpcc
from .runners.run_ycsb import run_ycsb
from .runners.utilities import kill_exps, clear_cxl_memory


BASE_ARGS = {
    "log_path": "",
    "wal_group_commit_time": 0,
    "wal_group_commit_size": 0,
    "time_to_run": 60,
    "time_to_warmup": 30,
    "time_to_cooldown": 0,
    "cxl_worker_group_size": 3,
    "cxl_trans_entry_size": 128,
    "cxl_trans_entry_num": 512,
    "hw_cc_budget": 1024 * 1024 * 1,
    "pasha_move_out_budget_mode": "bytes",
    "pasha_record_budget": 524288,
    "debug": False,
    "gradus_hotset_window_ms": 5000,
    "gradus_hotset_heap_capacity": 1024,
    "gradus_hotset_size": 8192,
    "gradus_hotset_sample_ring_capacity": 1048576,
    "gradus_hotset_sketch_width": 20480,
    "gradus_hotset_sketch_depth": 8,
    "gradus_hotset_sample_decay_shift": 1,
    "gradus_hotset_reuse_difference_rate": 0.05,
    "gradus_promotion_sample_probability": 0.0,
    "gradus_promotion_local_memory_bytes": 0,
    "gradus_promotion_max_slots": 65536,
    "gradus_promotion_local_sketch_width": 2048,
    "gradus_promotion_local_sketch_depth": 4,
    "gradus_promotion_remote_sketch_width": 2048,
    "gradus_promotion_remote_sketch_depth": 4,
    "gradus_promotion_sketch_decay_interval_ms": 1000,
    "gradus_promotion_sketch_decay_shift": 1,
    "gradus_promotion_clock_scan_limit": 16,
}

BASE_MATRIX = {
    ("host_num", "worker_num"): [
        # (2, 8),
        # (4, 4),
        # (8, 2),
        (8, 3),
        # (12, 3),
    ],
    "gradus_hotset_sample_probability": [
        # 0.0,
        0.5,
        # 1.0,
    ],
    "gradus_promotion_sample_probability": [
        0.0,
        # 0.01,
        # 0.1,
        # 0.15,
        # 0.25,
        # 0.5,
    ],
    "gradus_promotion_local_memory_bytes": [
        1024 * 1024 * 64,
    ],
    ("gradus_hotset_heap_capacity", "gradus_hotset_sketch_width", "gradus_hotset_size", "pasha_record_budget"): [
        # (0, 0, 0),
        # (8192, 16384, 65536),
        # (32768, 65536, 262144),
        # (65536, 131072, 524288),
        # (131072, 262144, 1048576),
        # (262144, 524288, 2097152),
        # (524288, 1048576, 4194304),
        # (1048576, 2097152, 8388608),
        (3145728, 3145728, 2097152, 2097152),
        # (3145728, 3145728, 1572864, 1572864),
    ],
    "protocol": [
        # "Sundial",
        # "hot_occ-cold_occ",
        # "TwoPLPasha",
        # "PashaLog",
        # "hot_occ-cold_occ",
        # "hot_occ-cold_2pl",
        "hot_2pl-cold_2pl",
        # "hot_wait_die_2pl-cold_2pl",
        # "hot_wait_die_2pl-cold_2pl",
    ],
}

BASE_TPCC_ARGS = {
    **BASE_ARGS,
    "partition_num": 24,
    # "time_to_run": 45,
    # "time_to_warmup": 30,
    # "time_to_cooldown": 0,
    "query_type": "mixed",
    "check_consistency": False,
}

BASE_YCSB_ARGS = {
    **BASE_ARGS,
    "partition_num": 24,
    "query_type": "rmw",
    "read_only_ratio": 0,
    "cross_ratio": 100,
    "zipf_theta": 0.99,
    "num_key": 100000,
}

TPCC_MATRIX = {
    **BASE_MATRIX,
    ("neworder_remote_ratio", "payment_remote_ratio"): [
        # (0, 0),
        # (1, 15),
        # (10, 30),
        # (30, 45),
        # (50, 60),
        # (70, 75),
        (90, 90),
    ],
}

YCSB_MATRIX = {
    **BASE_MATRIX,
    "zipf_theta": [
        # 0.3,
        # 0.5,
        # 0.7,
        # 0.8,
        # 0.9,
        # 0.95,
        0.99,
    ],
    "read_write_ratio": [
        # 0,
        # 10,
        # 50,
        # 95,
        100,
    ],
    "num_key": [
        # 50000,
        100000,
        # 200000,
        # 400000,
        # 600000,
    ],
}


def iter_experiment_configs(
    base_args: dict = BASE_TPCC_ARGS,
    matrix: dict[str | tuple[str, ...], Iterable] = TPCC_MATRIX,
) -> Iterable[dict]:
    keys = list(matrix.keys())
    for values in product(*(matrix[key] for key in keys)):
        config = dict(base_args)
        for key, value in zip(keys, values):
            if isinstance(key, tuple):
                config.update(zip(key, value))
            else:
                config[key] = value
        yield config


def run_experiment(runner, config: dict):
    kill_exps()
    clear_cxl_memory()
    sleep(3)
    runner(**config)


def main():
    # for config in iter_experiment_configs(BASE_TPCC_ARGS, TPCC_MATRIX):
    #     run_experiment(run_tpcc, config)
    for config in iter_experiment_configs(BASE_YCSB_ARGS, YCSB_MATRIX):
        run_experiment(run_ycsb, config)


if __name__ == "__main__":
    main()