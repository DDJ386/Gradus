from itertools import product
from time import sleep
from typing import Iterable
from .runners.run_tpcc import run_tpcc
from .runners.utilities import kill_exps, clear_cxl_memory


BASE_TPCC_ARGS = {
    "partition_num": 8,
    "log_path": "",
    "wal_group_commit_time": 0,
    "wal_group_commit_size": 0,
    "time_to_run": 30,
    "time_to_warmup": 15,
    "time_to_cooldown": 1,
    "use_cxl_transport": True,
    "cxl_trans_entry_size": 512,
    "cxl_trans_entry_num": 1024,
    "protocol": "Gradus",
    "query_type": "mixed",
    "check_consistency": False,
    "gradus_hotset_window_ms": 5000,
    "gradus_hotset_heap_capacity": 1024,
    "gradus_hotset_size": 1048576,
    "gradus_hotset_sketch_width": 2048,
    "gradus_hotset_sketch_depth": 4,
    "gradus_hotset_sample_decay_factor": 0.5,
    "gradus_hotset_reuse_difference_rate": 0.2,
    "debug": False,
}

MATRIX = {
    ("neworder_remote_ratio", "payment_remote_ratio"): [
        (0, 0),
        (10, 15),
        (20, 30),
        (30, 45),
        (40, 60),
        (50, 75),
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
        0.25,
        # 0.5,
        # 1.0,
    ],
    ("gradus_hotset_heap_capacity", "gradus_hotset_sketch_width"): [
        # (1024, 2048),
        # (2048, 4096),
        # (4096, 8192),
        # (8192, 16384),
        # (16384, 32768),
        # (32768, 65536),
        # (65536, 131072),
        (131072, 262144),
    ],
}


def iter_experiment_configs(
    base_args: dict = BASE_TPCC_ARGS,
    matrix: dict[str | tuple[str, ...], Iterable] = MATRIX,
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


def run_experiment(config: dict):
    kill_exps()
    clear_cxl_memory()
    sleep(3)
    run_tpcc(**config)


def main():
    for config in iter_experiment_configs():
        run_experiment(config)


if __name__ == "__main__":
    main()
