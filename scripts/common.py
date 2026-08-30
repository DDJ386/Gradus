import re
from string import Template


TPCC_LOG_FILE_RE = re.compile(
    r"^(?P<protocol>.+)_hn(?P<host_num>\d+)_pn(?P<partition_num>\d+)_w(?P<worker_num>\d+)"
    r"_h(?P<host_id>\d+)_(?P<query_type>.+)_n(?P<neworder_ratio>\d+)_p(?P<payment_ratio>\d+)"
    r"_ghsp(?P<gradus_hotset_sample_probability>\d+(?:\.\d+)?)"
    r"_ghwm(?P<gradus_hotset_window_ms>\d+)"
    r"_ghhc(?P<gradus_hotset_heap_capacity>\d+)"
    r"(?:_ghs(?P<gradus_hotset_size>\d+))?"
    r"_ghsw(?P<gradus_hotset_sketch_width>\d+)"
    r"_ghsd(?P<gradus_hotset_sketch_depth>\d+)"
    r"(?:_ghds(?P<gradus_hotset_sample_decay_shift>\d+)"
    r"|_ghdf(?P<gradus_hotset_sample_decay_factor>\d+(?:\.\d+)?))?"
    r"(?:_gps(?P<gradus_promotion_sample_probability>\d+(?:\.\d+)?(?:e[+-]?\d+)?)"
    r"_gpb(?P<gradus_promotion_local_memory_bytes>\d+)"
    r"_gpn(?P<gradus_promotion_max_slots>\d+)"
    r"_gpl(?P<gradus_promotion_local_sketch_width>\d+)x(?P<gradus_promotion_local_sketch_depth>\d+)"
    r"_gpr(?P<gradus_promotion_remote_sketch_width>\d+)x(?P<gradus_promotion_remote_sketch_depth>\d+)"
    r"_gpd(?P<gradus_promotion_sketch_decay_interval_ms>\d+)x"
    r"(?P<gradus_promotion_sketch_decay_shift>\d+)"
    r"_gpc(?P<gradus_promotion_clock_scan_limit>\d+))?\.log$"
)


YCSB_LOG_FILE_RE = re.compile(
    r"^(?P<protocol>.+)_hn(?P<host_num>\d+)_pn(?P<partition_num>\d+)_w(?P<worker_num>\d+)"
    r"_h(?P<host_id>\d+)_(?P<query_type>.+)_ro(?P<read_only_ratio>\d+)"
    r"_rw(?P<read_write_ratio>\d+)_co(?P<cross_ratio>\d+)_z(?P<zipf_theta>\d+(?:\.\d+)?)"
    r"(?:_k(?P<num_key>\d+))?"
    r"_ghsp(?P<gradus_hotset_sample_probability>\d+(?:\.\d+)?)"
    r"_ghwm(?P<gradus_hotset_window_ms>\d+)"
    r"_ghhc(?P<gradus_hotset_heap_capacity>\d+)"
    r"(?:_ghs(?P<gradus_hotset_size>\d+))?"
    r"_ghsw(?P<gradus_hotset_sketch_width>\d+)"
    r"_ghsd(?P<gradus_hotset_sketch_depth>\d+)"
    r"(?:_ghds(?P<gradus_hotset_sample_decay_shift>\d+)"
    r"|_ghdf(?P<gradus_hotset_sample_decay_factor>\d+(?:\.\d+)?))?"
    r"(?:_gps(?P<gradus_promotion_sample_probability>\d+(?:\.\d+)?(?:e[+-]?\d+)?)"
    r"_gpb(?P<gradus_promotion_local_memory_bytes>\d+)"
    r"_gpn(?P<gradus_promotion_max_slots>\d+)"
    r"_gpl(?P<gradus_promotion_local_sketch_width>\d+)x(?P<gradus_promotion_local_sketch_depth>\d+)"
    r"_gpr(?P<gradus_promotion_remote_sketch_width>\d+)x(?P<gradus_promotion_remote_sketch_depth>\d+)"
    r"_gpd(?P<gradus_promotion_sketch_decay_interval_ms>\d+)x"
    r"(?P<gradus_promotion_sketch_decay_shift>\d+)"
    r"_gpc(?P<gradus_promotion_clock_scan_limit>\d+))?\.log$"
)


def make_tpcc_logfile_name_template(
    *,
    protocol: str,
    host_num: int,
    partition_num: int,
    worker_num: int,
    query_type: str,
    neworder_remote_ratio: int,
    payment_remote_ratio: int,
    gradus_hotset_sample_probability: float,
    gradus_hotset_window_ms: int,
    gradus_hotset_heap_capacity: int,
    gradus_hotset_size: int,
    gradus_hotset_sketch_width: int,
    gradus_hotset_sketch_depth: int,
    gradus_hotset_sample_decay_shift: int,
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
) -> Template:
    return Template(
        f"{protocol}_hn{host_num}_pn{partition_num}_w{worker_num}_h${{host_id}}_{query_type}"
        f"_n{neworder_remote_ratio}_p{payment_remote_ratio}"
        f"_ghsp{gradus_hotset_sample_probability}"
        f"_ghwm{gradus_hotset_window_ms}"
        f"_ghhc{gradus_hotset_heap_capacity}"
        f"_ghs{gradus_hotset_size}"
        f"_ghsw{gradus_hotset_sketch_width}"
        f"_ghsd{gradus_hotset_sketch_depth}"
        f"_ghds{gradus_hotset_sample_decay_shift}"
        f"_gps{gradus_promotion_sample_probability}"
        f"_gpb{gradus_promotion_local_memory_bytes}"
        f"_gpn{gradus_promotion_max_slots}"
        f"_gpl{gradus_promotion_local_sketch_width}x{gradus_promotion_local_sketch_depth}"
        f"_gpr{gradus_promotion_remote_sketch_width}x{gradus_promotion_remote_sketch_depth}"
        f"_gpd{gradus_promotion_sketch_decay_interval_ms}x{gradus_promotion_sketch_decay_shift}"
        f"_gpc{gradus_promotion_clock_scan_limit}.log"
    )


def make_ycsb_logfile_name_template(
    *,
    protocol: str,
    host_num: int,
    partition_num: int,
    worker_num: int,
    query_type: str,
    read_only_ratio: int,
    read_write_ratio: int,
    cross_ratio: int,
    zipf_theta: float,
    gradus_hotset_sample_probability: float,
    gradus_hotset_window_ms: int,
    gradus_hotset_heap_capacity: int,
    gradus_hotset_size: int,
    gradus_hotset_sketch_width: int,
    gradus_hotset_sketch_depth: int,
    gradus_hotset_sample_decay_shift: int,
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
    num_key: int | None = None,
) -> Template:
    return Template(
        f"{protocol}_hn{host_num}_pn{partition_num}_w{worker_num}_h${{host_id}}_{query_type}"
        f"_ro{read_only_ratio}_rw{read_write_ratio}_co{cross_ratio}_z{zipf_theta}"
        f"{f'_k{num_key}' if num_key is not None else ''}"
        f"_ghsp{gradus_hotset_sample_probability}"
        f"_ghwm{gradus_hotset_window_ms}"
        f"_ghhc{gradus_hotset_heap_capacity}"
        f"_ghs{gradus_hotset_size}"
        f"_ghsw{gradus_hotset_sketch_width}"
        f"_ghsd{gradus_hotset_sketch_depth}"
        f"_ghds{gradus_hotset_sample_decay_shift}"
        f"_gps{gradus_promotion_sample_probability}"
        f"_gpb{gradus_promotion_local_memory_bytes}"
        f"_gpn{gradus_promotion_max_slots}"
        f"_gpl{gradus_promotion_local_sketch_width}x{gradus_promotion_local_sketch_depth}"
        f"_gpr{gradus_promotion_remote_sketch_width}x{gradus_promotion_remote_sketch_depth}"
        f"_gpd{gradus_promotion_sketch_decay_interval_ms}x{gradus_promotion_sketch_decay_shift}"
        f"_gpc{gradus_promotion_clock_scan_limit}.log"
    )
