import math
import re

from dataclasses import dataclass
from pathlib import Path
from scripts.common import YCSB_LOG_FILE_RE
from .common import (
    ACCESS_RE,
    ABORT_RATE_RE,
    DISTRIBUTED_TRANSACTION_RE,
    FINAL_HOTSET_RE,
    LOCAL_PROCESS_RE,
    LOCAL_WORK_RE,
    MESSAGE_WAIT_RE,
    PROMOTION_SUMMARY_RE,
    TXN_COMMIT_LATENCY_RE,
    THROUGHPUT_RE,
)


SUMMARY_TIMING_FIELDS = {
    "acquire_lock": "commit acquire_lock",
    "read_validation": "commit read_validation",
    "insert_prepare": "commit insert_prepare",
    "commit_prepare": "commit_prepare",
    "commit_work": "commit_work",
    "write_back": "write_back",
    "unlock": "unlock",
    "persistence": "persistence",
    "replication": "replication",
    "handle_request": "handle_request",
}
SUMMARY_TIMING_RE = {
    field: re.compile(rf"{re.escape(label)}:\s*(?P<value>[^\s,]+)\s*us")
    for field, label in SUMMARY_TIMING_FIELDS.items()
}


def optional_int(match: re.Match[str], group: str) -> int | None:
    value = match.group(group)
    return int(value) if value is not None else None


def optional_float(match: re.Match[str], group: str) -> float | None:
    value = match.group(group)
    return float(value) if value is not None else None


@dataclass(frozen=True)
class YCSBRecord:
    protocol: str
    query_type: str
    host_num: int
    worker_num: int
    partition_num: int
    host_id: int
    read_only_ratio: int
    read_write_ratio: int
    cross_ratio: int
    zipf_theta: float
    num_key: int
    gradus_hotset_sample_probability: float
    gradus_hotset_window_ms: int
    gradus_hotset_heap_capacity: int
    gradus_hotset_size: int | None
    gradus_hotset_sketch_width: int
    gradus_hotset_sketch_depth: int
    gradus_hotset_sample_decay_shift: int | None
    gradus_promotion_sample_probability: float | None
    gradus_promotion_local_memory_bytes: int | None
    gradus_promotion_max_slots: int | None
    gradus_promotion_local_sketch_width: int | None
    gradus_promotion_local_sketch_depth: int | None
    gradus_promotion_remote_sketch_width: int | None
    gradus_promotion_remote_sketch_depth: int | None
    gradus_promotion_sketch_decay_interval_ms: int | None
    gradus_promotion_sketch_decay_shift: int | None
    gradus_promotion_clock_scan_limit: int | None
    throughput: float
    abort_rate: float
    local_work: float | None
    local_process: float | None
    message_wait: float | None
    p50_latency: float | None
    p99_latency: float | None
    distributed_transaction: float | None
    distributed_transaction_rate: float | None
    final_hotset_size: int | None
    final_hotset_capacity: int | None
    acquire_lock: float | None
    read_validation: float | None
    insert_prepare: float | None
    commit_prepare: float | None
    commit_work: float | None
    write_back: float | None
    unlock: float | None
    persistence: float | None
    replication: float | None
    handle_request: float | None
    promotion_count: int | None
    promoted_bytes: int | None
    demotion_count: int | None
    demoted_bytes: int | None
    local_value_accesses: int | None
    cxl_value_accesses: int | None
    access: int | None
    access_with_req: int | None
    access_with_req_rate: float | None


def parse_log_file(log_file: Path) -> YCSBRecord | None:
    match = YCSB_LOG_FILE_RE.match(log_file.name)
    if match is None:
        return None

    protocol = match.group("protocol")
    query_type = match.group("query_type")
    host_num = int(match.group("host_num"))
    partition_num = int(match.group("partition_num"))
    worker_num = int(match.group("worker_num"))
    host_id = int(match.group("host_id"))
    read_only_ratio = int(match.group("read_only_ratio"))
    read_write_ratio = int(match.group("read_write_ratio"))
    cross_ratio = int(match.group("cross_ratio"))
    zipf_theta = float(match.group("zipf_theta"))
    num_key = int(match.group("num_key"))
    gradus_hotset_sample_probability = float(match.group("gradus_hotset_sample_probability"))
    gradus_hotset_window_ms = int(match.group("gradus_hotset_window_ms"))
    gradus_hotset_heap_capacity = int(match.group("gradus_hotset_heap_capacity"))
    gradus_hotset_size_group = match.group("gradus_hotset_size")
    gradus_hotset_size = int(gradus_hotset_size_group) if gradus_hotset_size_group is not None else None
    gradus_hotset_sketch_width = int(match.group("gradus_hotset_sketch_width"))
    gradus_hotset_sketch_depth = int(match.group("gradus_hotset_sketch_depth"))
    gradus_hotset_sample_decay_shift_group = match.group("gradus_hotset_sample_decay_shift")
    gradus_hotset_sample_decay_shift = (
        int(gradus_hotset_sample_decay_shift_group)
        if gradus_hotset_sample_decay_shift_group is not None
        else None
    )
    gradus_promotion_sample_probability = optional_float(match, "gradus_promotion_sample_probability")
    gradus_promotion_local_memory_bytes = optional_int(match, "gradus_promotion_local_memory_bytes")
    gradus_promotion_max_slots = optional_int(match, "gradus_promotion_max_slots")
    gradus_promotion_local_sketch_width = optional_int(match, "gradus_promotion_local_sketch_width")
    gradus_promotion_local_sketch_depth = optional_int(match, "gradus_promotion_local_sketch_depth")
    gradus_promotion_remote_sketch_width = optional_int(match, "gradus_promotion_remote_sketch_width")
    gradus_promotion_remote_sketch_depth = optional_int(match, "gradus_promotion_remote_sketch_depth")
    gradus_promotion_sketch_decay_interval_ms = optional_int(
        match, "gradus_promotion_sketch_decay_interval_ms"
    )
    gradus_promotion_sketch_decay_shift = optional_int(match, "gradus_promotion_sketch_decay_shift")
    gradus_promotion_clock_scan_limit = optional_int(match, "gradus_promotion_clock_scan_limit")

    throughput = None
    abort_rate = None
    local_work = None
    local_process = None
    message_wait = None
    p50_latencies = []
    p99_latencies = []
    distributed_transaction = None
    distributed_transaction_rate = None
    final_hotset_size = None
    final_hotset_capacity = None
    access = None
    access_with_req = None
    access_with_req_rate = None
    promotion_stats = {field: None for field in (
        "promotion_count", "promoted_bytes", "demotion_count", "demoted_bytes",
        "local_value_accesses", "cxl_value_accesses")}
    timing_fields: dict[str, float | None] = {field: None for field in SUMMARY_TIMING_FIELDS}

    with log_file.open("r", errors="ignore") as handle:
        for line in handle:
            if "Summary" in line:
                throughput_match = THROUGHPUT_RE.search(line)
                if throughput_match:
                    throughput = float(throughput_match.group("throughput"))

                abort_rate_match = ABORT_RATE_RE.search(line)
                if abort_rate_match:
                    abort_rate = float(abort_rate_match.group("abort_rate"))

                local_work_match = LOCAL_WORK_RE.search(line)
                if local_work_match:
                    local_work = float(local_work_match.group("local_work"))

                local_process_match = LOCAL_PROCESS_RE.search(line)
                if local_process_match:
                    local_process = float(local_process_match.group("local_process"))

                message_wait_match = MESSAGE_WAIT_RE.search(line)
                if message_wait_match:
                    message_wait = float(message_wait_match.group("message_wait"))

            latency_match = TXN_COMMIT_LATENCY_RE.search(line)
            if latency_match:
                p50_latencies.append(float(latency_match.group("p50_latency")))
                p99_latencies.append(float(latency_match.group("p99_latency")))

                distributed_transaction_match = DISTRIBUTED_TRANSACTION_RE.search(line)
                if distributed_transaction_match:
                    distributed_transaction = float(distributed_transaction_match.group("distributed_transaction"))
                    distributed_transaction_rate = float(distributed_transaction_match.group("distributed_transaction_rate"))

                access_match = ACCESS_RE.search(line)
                if access_match:
                    access = int(access_match.group("access"))
                    access_with_req = int(access_match.group("access_with_req"))
                    access_with_req_rate = float(access_match.group("access_with_req_rate"))

                for field, pattern in SUMMARY_TIMING_RE.items():
                    timing_match = pattern.search(line)
                    if timing_match:
                        timing_fields[field] = float(timing_match.group("value"))

            if "final hotset size:" in line:
                final_hotset_match = FINAL_HOTSET_RE.search(line)
                if final_hotset_match:
                    final_hotset_size = int(final_hotset_match.group("final_hotset_size"))
                    final_hotset_capacity = int(final_hotset_match.group("final_hotset_capacity"))

            if "Gradus promotion summary:" in line:
                promotion_match = PROMOTION_SUMMARY_RE.search(line)
                if promotion_match:
                    promotion_stats = {field: int(value) for field, value in promotion_match.groupdict().items()}

    if throughput is None or abort_rate is None:
        raise ValueError(f"{log_file}: missing final average commit or abort_rate summary")

    if not math.isfinite(throughput) or not math.isfinite(abort_rate):
        raise ValueError(
            f"{log_file}: non-finite final summary metrics: throughput={throughput}, abort_rate={abort_rate}"
        )

    return YCSBRecord(
        protocol=protocol,
        query_type=query_type,
        host_num=host_num,
        worker_num=worker_num,
        partition_num=partition_num,
        host_id=host_id,
        read_only_ratio=read_only_ratio,
        read_write_ratio=read_write_ratio,
        cross_ratio=cross_ratio,
        zipf_theta=zipf_theta,
        num_key=num_key,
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
        throughput=throughput,
        abort_rate=abort_rate,
        local_work=local_work,
        local_process=local_process,
        message_wait=message_wait,
        p50_latency=sum(p50_latencies) / len(p50_latencies) if p50_latencies else None,
        p99_latency=sum(p99_latencies) / len(p99_latencies) if p99_latencies else None,
        distributed_transaction=distributed_transaction,
        distributed_transaction_rate=distributed_transaction_rate,
        final_hotset_size=final_hotset_size,
        final_hotset_capacity=final_hotset_capacity,
        acquire_lock=timing_fields["acquire_lock"],
        read_validation=timing_fields["read_validation"],
        insert_prepare=timing_fields["insert_prepare"],
        commit_prepare=timing_fields["commit_prepare"],
        commit_work=timing_fields["commit_work"],
        write_back=timing_fields["write_back"],
        unlock=timing_fields["unlock"],
        persistence=timing_fields["persistence"],
        replication=timing_fields["replication"],
        handle_request=timing_fields["handle_request"],
        **promotion_stats,
        access=access,
        access_with_req=access_with_req,
        access_with_req_rate=access_with_req_rate,
    )


def parse_log_files(log_dir: str) -> list[YCSBRecord]:
    log_dir_path = Path(log_dir)
    records: list[YCSBRecord] = list()
    for log_file in log_dir_path.iterdir():
        if not log_file.is_file():
            continue

        record = parse_log_file(log_file)
        if record is not None:
            records.append(record)

    return records


if __name__ == "__main__":
    from .parse_args import Args, parse_args

    args: Args = parse_args()

    records: list[YCSBRecord] = parse_log_files(args.log_dir)

    print(f"Parsed {len(records)} records from {args.log_dir}")
