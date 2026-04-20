import os
import statistics

from scripts.parse.parse_args import Args, parse_args
from ..parse.parse_tpcc import parse_log_files, TPCCRecord
from .common import THROUGHPUT_FORMATTER, ABORT_FORMATTER, plot_line_chart

def plot_fix_host_num(host_num: int, neworder_ratio: int, payment_ratio: int, records: list[TPCCRecord], output_dir: str | os.PathLike):
    gradus_fixed_hosts = [
        record
        for record in records
        if record.protocol == "Gradus"
        and record.host_num == host_num
        and record.neworder_ratio == neworder_ratio
        and record.payment_ratio == payment_ratio
    ]
    tigon_fixed_hosts = [
        record
        for record in records
        if record.protocol == "TwoPLPasha"
        and record.host_num == host_num
        and record.neworder_ratio == neworder_ratio
        and record.payment_ratio == payment_ratio
    ]

    gradus_fixed_hosts.sort(key=lambda r: (r.worker_num, r.host_id))
    tigon_fixed_hosts.sort(key=lambda r: (r.worker_num, r.host_id))

    from itertools import groupby

    gradus_fixed_hosts_throuhput = list()
    gradus_fixed_hosts_abort_rate = list()
    for worker_num, group in groupby(gradus_fixed_hosts, lambda r: r.worker_num):
        throughputs, abort_rates = map(list,zip(*[(record.throughput, record.abort_rate) for record in group]))
        thoughput = statistics.mean(throughputs)
        abort_rate = statistics.mean(abort_rates)

        gradus_fixed_hosts_throuhput.append((worker_num, thoughput))
        gradus_fixed_hosts_abort_rate.append((worker_num, abort_rate))

    tigon_fixed_hosts_throuhput = list()
    tigon_fixed_hosts_abort_rate = list()
    for worker_num, group in groupby(tigon_fixed_hosts, lambda r: r.worker_num):
        throughputs, abort_rates = map(list,zip(*[(record.throughput, record.abort_rate) for record in group]))
        thoughput = statistics.mean(throughputs)
        abort_rate = statistics.mean(abort_rates)

        tigon_fixed_hosts_throuhput.append((worker_num, thoughput))
        tigon_fixed_hosts_abort_rate.append((worker_num, abort_rate))

    os.makedirs(output_dir, exist_ok=True)

    assert len(gradus_fixed_hosts_throuhput) == len(tigon_fixed_hosts_throuhput)

    worker_num = [record[0] for record in gradus_fixed_hosts_throuhput]
    throughput = [
        ([record[1] for record in gradus_fixed_hosts_throuhput], "Ownership"),
        ([record[1] for record in tigon_fixed_hosts_throuhput], "TwoPLPasha"),
    ]
    abort_rate = [
        ([record[1] for record in gradus_fixed_hosts_abort_rate], "Ownership"),
        ([record[1] for record in tigon_fixed_hosts_abort_rate], "TwoPLPasha"),
    ]

    assert len(worker_num) == len(throughput[0][0]) == len(throughput[1][0])

    plot_line_chart(
        title=f"TPCC Throughput-Worker Number(Host Num={host_num},{neworder_ratio}/{payment_ratio})",
        x_values=worker_num,
        y_values=throughput,
        x_label="Worker Threads",
        y_label="Throughput",
        output_path=output_dir,
        x_formatter=None,
        y_formatter=THROUGHPUT_FORMATTER,
    )
    plot_line_chart(
        title=f"TPCC Abort Rate-Worker Number(Host Num={host_num},{neworder_ratio}/{payment_ratio})",
        x_values=worker_num,
        y_values=abort_rate,
        x_label="Worker Threads",
        y_label="Abort Rate",
        output_path=output_dir,
        x_formatter=None,
        y_formatter=ABORT_FORMATTER,
    )


if __name__ == "__main__":
    args: Args = parse_args()

    records: list[TPCCRecord] = parse_log_files(args.log_dir)

    for host_num in range(1, 5):
        for neworder_ratio, payment_ratio in [(0, 0), (10, 15)]:
            plot_fix_host_num(host_num, neworder_ratio, payment_ratio, records, output_dir=args.output_dir)
