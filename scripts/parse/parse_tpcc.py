import math
import sys

from dataclasses import dataclass
from pathlib import Path
from .common import LOG_FILE_RE, THROUGHPUT_RE, ABORT_RATE_RE


CONSISTENCY_CHECK_MARKER = "TPC-C consistency check passed!"



@dataclass(frozen=True)
class TPCCRecord:
    protocol: str
    host_num: int
    worker_num: int
    partition_num: int
    host_id: int
    neworder_ratio: int
    payment_ratio: int
    throughput: float
    abort_rate: float


def parse_log_file(log_file: Path) -> TPCCRecord | None:
    match = LOG_FILE_RE.match(log_file.name)
    if match is None:
        return None

    protocol = match.group("protocol")
    host_num = int(match.group("host_num"))
    partition_num = int(match.group("partition_num"))
    worker_num = int(match.group("worker_num"))
    host_id = int(match.group("host_id"))
    neworder_ratio = int(match.group("neworder_ratio"))
    payment_ratio = int(match.group("payment_ratio"))

    throughput = None
    abort_rate = None
    consistency_check_count = 0

    with log_file.open("r") as handle:
        for line in handle:
            consistency_check_count += line.count(CONSISTENCY_CHECK_MARKER)

            if "average commit:" in line:
                throughput_match = THROUGHPUT_RE.search(line)
                if throughput_match:
                    throughput = float(throughput_match.group("throughput"))

            if "abort_rate:" in line:
                abort_rate_match = ABORT_RATE_RE.search(line)
                if abort_rate_match:
                    abort_rate = float(abort_rate_match.group("abort_rate"))

    if consistency_check_count != 2:
        print(
            f"WARNING: {log_file} has {consistency_check_count} occurrences of '{CONSISTENCY_CHECK_MARKER}' (expected 2)",
            file=sys.stderr,
        )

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
