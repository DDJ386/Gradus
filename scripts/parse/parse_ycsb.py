import math
import re

from dataclasses import dataclass
from pathlib import Path
from scripts.common import YCSB_LOG_FILE_RE
from .common import (
    ABORT_RATE_RE,
    DISTRIBUTED_TRANSACTION_RE,
    FINAL_HOTSET_RE,
    LOCAL_PROCESS_RE,
    LOCAL_WORK_RE,
    MESSAGE_WAIT_RE,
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
    "allocate_value_buffer": "allocate_value_buffer",
    "stall": "stall",
}
SUMMARY_TIMING_RE = {
    field: re.compile(rf"{re.escape(label)}:\s*(?P<value>[^\s,]+)\s*us")
    for field, label in SUMMARY_TIMING_FIELDS.items()
}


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
    gradus_hotset_sample_probability: float
    gradus_hotset_window_ms: int
    gradus_hotset_heap_capacity: int
    gradus_hotset_size: int | None
    gradus_hotset_sketch_width: int
    gradus_hotset_sketch_depth: int
    gradus_hotset_sample_decay_factor: float | None
    throughput: float
    abort_rate: float
    local_work: float | None
    local_process: float | None
    message_wait: float | None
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
    allocate_value_buffer: float | None
    stall: float | None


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
    gradus_hotset_sample_probability = float(match.group("gradus_hotset_sample_probability"))
    gradus_hotset_window_ms = int(match.group("gradus_hotset_window_ms"))
    gradus_hotset_heap_capacity = int(match.group("gradus_hotset_heap_capacity"))
    gradus_hotset_size_group = match.group("gradus_hotset_size")
    gradus_hotset_size = int(gradus_hotset_size_group) if gradus_hotset_size_group is not None else None
    gradus_hotset_sketch_width = int(match.group("gradus_hotset_sketch_width"))
    gradus_hotset_sketch_depth = int(match.group("gradus_hotset_sketch_depth"))
    gradus_hotset_sample_decay_factor_group = match.group("gradus_hotset_sample_decay_factor")
    gradus_hotset_sample_decay_factor = (
        float(gradus_hotset_sample_decay_factor_group)
        if gradus_hotset_sample_decay_factor_group is not None
        else None
    )

    throughput = None
    abort_rate = None
    local_work = None
    local_process = None
    message_wait = None
    distributed_transaction = None
    distributed_transaction_rate = None
    final_hotset_size = None
    final_hotset_capacity = None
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

                distributed_transaction_match = DISTRIBUTED_TRANSACTION_RE.search(line)
                if distributed_transaction_match:
                    distributed_transaction = float(distributed_transaction_match.group("distributed_transaction"))
                    distributed_transaction_rate = float(distributed_transaction_match.group("distributed_transaction_rate"))

                for field, pattern in SUMMARY_TIMING_RE.items():
                    timing_match = pattern.search(line)
                    if timing_match:
                        timing_fields[field] = float(timing_match.group("value"))

            if "final hotset size:" in line:
                final_hotset_match = FINAL_HOTSET_RE.search(line)
                if final_hotset_match:
                    final_hotset_size = int(final_hotset_match.group("final_hotset_size"))
                    final_hotset_capacity = int(final_hotset_match.group("final_hotset_capacity"))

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
        gradus_hotset_sample_probability=gradus_hotset_sample_probability,
        gradus_hotset_window_ms=gradus_hotset_window_ms,
        gradus_hotset_heap_capacity=gradus_hotset_heap_capacity,
        gradus_hotset_size=gradus_hotset_size,
        gradus_hotset_sketch_width=gradus_hotset_sketch_width,
        gradus_hotset_sketch_depth=gradus_hotset_sketch_depth,
        gradus_hotset_sample_decay_factor=gradus_hotset_sample_decay_factor,
        throughput=throughput,
        abort_rate=abort_rate,
        local_work=local_work,
        local_process=local_process,
        message_wait=message_wait,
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
        allocate_value_buffer=timing_fields["allocate_value_buffer"],
        stall=timing_fields["stall"],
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
