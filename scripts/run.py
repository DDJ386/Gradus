from itertools import product
from time import sleep
from typing import Iterable
from .runners.run_tpcc import run_tpcc
from .runners.run_ycsb import run_ycsb
from .runners.utilities import kill_exps, clear_cxl_memory


BASE_TPCC_ARGS = {
    "partition_num": 32,
    "log_path": "",
    "wal_group_commit_time": 0,
    "wal_group_commit_size": 0,
    "time_to_run": 40,
    "time_to_warmup": 30,
    "time_to_cooldown": 0,
    "use_cxl_transport": True,
    "cxl_trans_entry_size": 512,
    "cxl_trans_entry_num": 1024,
    "hw_cc_budget": 1024 * 1024 * 40,
    "query_type": "mixed",
    "check_consistency": False,
    "gradus_hotset_window_ms": 5000,
    "gradus_hotset_heap_capacity": 1024,
    "gradus_hotset_sample_ring_capacity": 1048576,
    "gradus_hotset_sketch_width": 20480,
    "gradus_hotset_sketch_depth": 8,
    "gradus_hotset_sample_decay_factor": 0.5,
    "gradus_hotset_reuse_difference_rate": 0.1,
    "debug": False,
}

TPCC_MATRIX = {
    "protocol":[
        # "TwoPLPasha",
        # "Gradus",
        "hot_occ-cold-occ",
        "hot_occ-cold_2pl",
        "hot_2pl-cold_2pl",
        # "hot_2pl-cold_occ",
    ],
    ("neworder_remote_ratio", "payment_remote_ratio"): [
        # (0, 0),
        # (10, 15),
        # (20, 30),
        # (30, 45),
        # (40, 60),
        # (50, 75),
        (60, 90),
    ],
    ("host_num", "worker_num"): [
        # (2, 8),
        # (4, 4),
        (8, 2),
    ],
    "gradus_hotset_sample_probability": [
        # 0.0,
        # 0.01,
        # 0.05,
        # 0.1,
        # 0.15,
        # 0.25,
        # 0.5,
        # 0.8,
        1.0,
    ],
    ("gradus_hotset_heap_capacity", "gradus_hotset_sketch_width"): [
        # (0, 0),
        # (8192, 16384),
        # (32768, 65536),
        # (65536, 131072),
        # (131072, 262144),
        # (262144, 524288),
        (524288, 1048576),
        # (1048576, 2097152),
    ],
}

BASE_YCSB_ARGS = {
    "partition_num": 32,
    "log_path": "",
    "wal_group_commit_time": 0,
    "wal_group_commit_size": 0,
    "time_to_run": 40,
    "time_to_warmup": 30,
    "time_to_cooldown": 0,
    "use_cxl_transport": True,
    "cxl_trans_entry_size": 512,
    "cxl_trans_entry_num": 1024,
    "query_type": "rmw",
    "read_only_ratio": 90,
    "cross_ratio": 70,
    "zipf_theta": 0.7,
    "num_key": 30000,
    "debug": False,
    "gradus_hotset_window_ms": 5000,
    "gradus_hotset_heap_capacity": 1024,
    "gradus_hotset_sample_ring_capacity": 1048576,
    "gradus_hotset_sketch_width": 20480,
    "gradus_hotset_sketch_depth": 8,
    "gradus_hotset_sample_decay_factor": 0.5,
    "gradus_hotset_reuse_difference_rate": 0.1,
}

YCSB_MATRIX = {
    "protocol": [
        # "TwoPLPasha",
        # "Gradus",
        # "hot_occ-cold-occ",
        "hot_occ-cold_2pl",
        # "hot_2pl-cold_2pl",
        # "hot_2pl-cold_occ",
    ],
    ("host_num", "worker_num"): [
        # (2, 8),
        # (4, 4),
        (8, 2),
    ],
    "gradus_hotset_sample_probability": [
        # 0.0,
        # 0.01,
        # 0.05,
        # 0.1,
        # 0.15,
        # 0.25,
        # 0.5,
        # 0.8,
        1.0,
    ],
    ("gradus_hotset_heap_capacity", "gradus_hotset_sketch_width"): [
        # (0, 0),
        # (8192, 16384),
        # (32768, 65536),
        # (65536, 131072),
        # (131072, 262144),
        # (262144, 524288),
        (524288, 1048576),
        # (1048576, 2097152),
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
