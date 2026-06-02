import math

from dataclasses import dataclass
from pathlib import Path
from scripts.common import TPCC_LOG_FILE_RE
from .common import THROUGHPUT_RE, ABORT_RATE_RE


@dataclass(frozen=True)
class TPCCRecord:
    protocol: str
    host_num: int
    worker_num: int
    partition_num: int
    host_id: int
    neworder_ratio: int
    payment_ratio: int
    gradus_hotset_sample_probability: float
    gradus_hotset_window_ms: int
    gradus_hotset_heap_capacity: int
    gradus_hotset_size: int | None
    gradus_hotset_sketch_width: int
    gradus_hotset_sketch_depth: int
    gradus_hotset_sample_decay_factor: float | None
    throughput: float
    abort_rate: float


def parse_log_file(log_file: Path) -> TPCCRecord | None:
    match = TPCC_LOG_FILE_RE.match(log_file.name)
    if match is None:
        return None

    protocol = match.group("protocol")
    host_num = int(match.group("host_num"))
    partition_num = int(match.group("partition_num"))
    worker_num = int(match.group("worker_num"))
    host_id = int(match.group("host_id"))
    neworder_ratio = int(match.group("neworder_ratio"))
    payment_ratio = int(match.group("payment_ratio"))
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

    with log_file.open("r") as handle:
        for line in handle:
            if "average commit:" in line:
                throughput_match = THROUGHPUT_RE.search(line)
                if throughput_match:
                    throughput = float(throughput_match.group("throughput"))

            if "abort_rate:" in line:
                abort_rate_match = ABORT_RATE_RE.search(line)
                if abort_rate_match:
                    abort_rate = float(abort_rate_match.group("abort_rate"))

    if throughput is None or abort_rate is None:
        return None

    if not math.isfinite(throughput) or not math.isfinite(abort_rate):
        return None

    return TPCCRecord(
        protocol=protocol,
        host_num=host_num,
        worker_num=worker_num,
        partition_num=partition_num,
        host_id=host_id,
        neworder_ratio=neworder_ratio,
        payment_ratio=payment_ratio,
        gradus_hotset_sample_probability=gradus_hotset_sample_probability,
        gradus_hotset_window_ms=gradus_hotset_window_ms,
        gradus_hotset_heap_capacity=gradus_hotset_heap_capacity,
        gradus_hotset_size=gradus_hotset_size,
        gradus_hotset_sketch_width=gradus_hotset_sketch_width,
        gradus_hotset_sketch_depth=gradus_hotset_sketch_depth,
        gradus_hotset_sample_decay_factor=gradus_hotset_sample_decay_factor,
        throughput=throughput,
        abort_rate=abort_rate,
    )


def parse_log_files(log_dir: str) -> list[TPCCRecord]:
    log_dir_path = Path(log_dir)
    records: list[TPCCRecord] = list()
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

    records: list[TPCCRecord] = parse_log_files(args.log_dir)

    print(f"Parsed {len(records)} records from {args.log_dir}")
