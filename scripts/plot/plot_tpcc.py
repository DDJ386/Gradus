import os
import statistics

from itertools import groupby
from math import nan
from pathlib import Path
from scripts.parse.parse_args import Args, parse_args
from ..parse.parse_tpcc import parse_log_files, TPCCRecord
from .common import THROUGHPUT_FORMATTER, ABORT_FORMATTER, plot_line_chart
import matplotlib.pyplot as plt


def plot_fix_host_num(
    host_num: int, neworder_ratio: int, payment_ratio: int, records: list[TPCCRecord], output_dir: str | os.PathLike
):
    gradus_fixed_hosts = [
        record
        for record in records
        if record.protocol == "hot_occ-cold_occ"
        and record.host_num == host_num
        and record.neworder_ratio == neworder_ratio
        and record.payment_ratio == payment_ratio
    ]
    # tigon_fixed_hosts = [
    #     record
    #     for record in records
    #     if record.protocol == "TwoPLPasha"
    #     and record.host_num == host_num
    #     and record.neworder_ratio == neworder_ratio
    #     and record.payment_ratio == payment_ratio
    # ]

    gradus_fixed_hosts.sort(key=lambda r: (r.worker_num, r.host_id))
    # tigon_fixed_hosts.sort(key=lambda r: (r.worker_num, r.host_id))

    gradus_fixed_hosts_throuhput = list()
    gradus_fixed_hosts_abort_rate = list()
    for worker_num, group in groupby(gradus_fixed_hosts, lambda r: r.worker_num):
        throughputs, abort_rates = map(list, zip(*[(record.throughput, record.abort_rate) for record in group]))
        thoughput = sum(throughputs)
        abort_rate = statistics.mean(abort_rates)

        gradus_fixed_hosts_throuhput.append((worker_num, thoughput))
        gradus_fixed_hosts_abort_rate.append((worker_num, abort_rate))

    # tigon_fixed_hosts_throuhput = list()
    # tigon_fixed_hosts_abort_rate = list()
    # for worker_num, group in groupby(tigon_fixed_hosts, lambda r: r.worker_num):
    #     throughputs, abort_rates = map(list, zip(*[(record.throughput, record.abort_rate) for record in group]))
    #     thoughput = sum(throughputs)
    #     abort_rate = statistics.mean(abort_rates)

    #     tigon_fixed_hosts_throuhput.append((worker_num, thoughput))
    #     tigon_fixed_hosts_abort_rate.append((worker_num, abort_rate))

    os.makedirs(output_dir, exist_ok=True)

    # assert len(gradus_fixed_hosts_throuhput) == len(tigon_fixed_hosts_throuhput)

    worker_num = [record[0] for record in gradus_fixed_hosts_throuhput]
    throughput = [
        ([record[1] for record in gradus_fixed_hosts_throuhput], "Ownership"),
        # ([record[1] for record in tigon_fixed_hosts_throuhput], "TwoPLPasha"),
    ]
    abort_rate = [
        ([record[1] for record in gradus_fixed_hosts_abort_rate], "Ownership"),
        # ([record[1] for record in tigon_fixed_hosts_abort_rate], "TwoPLPasha"),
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


def plot_fix_local_conflict(
    confilct: int, neworder_ratio: int, payment_ratio: int, records: list[TPCCRecord], output_dir: str | os.PathLike
):
    gradus_fixed_local_conflict = [
        record
        for record in records
        if record.protocol == "hot_occ-cold_occ"
        and record.worker_num / (record.partition_num / record.host_num) == confilct
        and record.neworder_ratio == neworder_ratio
        and record.payment_ratio == payment_ratio
    ]
    # tigon_fixed_local_conflict = [
    #     record
    #     for record in records
    #     if record.protocol == "TwoPLPasha"
    #     and record.worker_num / (record.partition_num / record.host_num) == confilct
    #     and record.neworder_ratio == neworder_ratio
    #     and record.payment_ratio == payment_ratio
    # ]

    gradus_fixed_local_conflict.sort(key=lambda r: (r.host_num, r.host_id))
    # tigon_fixed_local_conflict.sort(key=lambda r: (r.host_num, r.host_id))

    gradus_fixed_local_conflict_throuhput = list()
    gradus_fixed_local_conflict_abort_rate = list()
    for host_num, group in groupby(gradus_fixed_local_conflict, lambda r: r.host_num):
        throughputs, abort_rates = map(list, zip(*[(record.throughput, record.abort_rate) for record in group]))
        thoughput = sum(throughputs)
        abort_rate = statistics.mean(abort_rates)

        gradus_fixed_local_conflict_throuhput.append((host_num, thoughput))
        gradus_fixed_local_conflict_abort_rate.append((host_num, abort_rate))

    # tigon_fixed_local_conflict_throuhput = list()
    # tigon_fixed_local_conflict_abort_rate = list()
    # for host_num, group in groupby(tigon_fixed_local_conflict, lambda r: r.host_num):
    #     throughputs, abort_rates = map(list, zip(*[(record.throughput, record.abort_rate) for record in group]))
    #     thoughput = sum(throughputs)
    #     abort_rate = statistics.mean(abort_rates)

    #     tigon_fixed_local_conflict_throuhput.append((host_num, thoughput))
    #     tigon_fixed_local_conflict_abort_rate.append((host_num, abort_rate))

    os.makedirs(output_dir, exist_ok=True)

    # assert len(gradus_fixed_local_conflict_throuhput) == len(tigon_fixed_local_conflict_throuhput)

    host_num = [record[0] for record in gradus_fixed_local_conflict_throuhput]
    throughput = [
        ([record[1] for record in gradus_fixed_local_conflict_throuhput], "Ownership"),
        # ([record[1] for record in tigon_fixed_local_conflict_throuhput], "TwoPLPasha"),
    ]
    abort_rate = [
        ([record[1] for record in gradus_fixed_local_conflict_abort_rate], "Ownership"),
        # ([record[1] for record in tigon_fixed_local_conflict_abort_rate], "TwoPLPasha"),
    ]

    assert len(host_num) == len(throughput[0][0]) == len(throughput[1][0])

    plot_line_chart(
        title=f"TPCC Throughput-Host Number({neworder_ratio}/{payment_ratio})",
        x_values=host_num,
        y_values=throughput,
        x_label="Hosts",
        y_label="Throughput",
        output_path=output_dir,
        x_formatter=None,
        y_formatter=THROUGHPUT_FORMATTER,
    )
    plot_line_chart(
        title=f"TPCC Abort Rate-Host Number({neworder_ratio}/{payment_ratio})",
        x_values=host_num,
        y_values=abort_rate,
        x_label="Hosts",
        y_label="Abort Rate",
        output_path=output_dir,
        x_formatter=None,
        y_formatter=ABORT_FORMATTER,
    )

def plot_fix_total_worker_num(
    total_worker_num: int,
    neworder_ratio: int,
    payment_ratio: int,
    records: list[TPCCRecord],
    output_dir: str | os.PathLike,
):
    gradus_fixed_total_worker_num = [
        record
        for record in records
        if record.protocol == "hot_occ-cold_occ"
        and record.worker_num * record.host_num == total_worker_num
        and record.neworder_ratio == neworder_ratio
        and record.payment_ratio == payment_ratio
    ]
    # tigon_fixed_total_worker_num = [
    #     record
    #     for record in records
    #     if record.protocol == "TwoPLPasha"
    #     and record.worker_num * record.host_num == total_worker_num
    #     and record.neworder_ratio == neworder_ratio
    #     and record.payment_ratio == payment_ratio
    # ]

    gradus_fixed_total_worker_num.sort(key=lambda r: (r.host_num, r.host_id))
    # tigon_fixed_total_worker_num.sort(key=lambda r: (r.host_num, r.host_id))

    gradus_fixed_total_worker_num_throuhput = list()
    gradus_fixed_total_worker_num_abort_rate = list()
    for host_num, group in groupby(gradus_fixed_total_worker_num, lambda r: r.host_num):
        throughputs, abort_rates = map(list, zip(*[(record.throughput, record.abort_rate) for record in group]))
        thoughput = sum(throughputs)
        abort_rate = statistics.mean(abort_rates)

        gradus_fixed_total_worker_num_throuhput.append((host_num, thoughput))
        gradus_fixed_total_worker_num_abort_rate.append((host_num, abort_rate))

    # tigon_fixed_total_worker_num_throuhput = list()
    # tigon_fixed_total_worker_num_abort_rate = list()
    # for host_num, group in groupby(tigon_fixed_total_worker_num, lambda r: r.host_num):
    #     throughputs, abort_rates = map(list, zip(*[(record.throughput, record.abort_rate) for record in group]))
    #     thoughput = sum(throughputs)
    #     abort_rate = statistics.mean(abort_rates)

    #     tigon_fixed_total_worker_num_throuhput.append((host_num, thoughput))
    #     tigon_fixed_total_worker_num_abort_rate.append((host_num, abort_rate))

    os.makedirs(output_dir, exist_ok=True)
    # assert len(gradus_fixed_total_worker_num_throuhput) == len(tigon_fixed_total_worker_num_throuhput)

    host_num = [record[0] for record in gradus_fixed_total_worker_num_throuhput]
    throughput = [
        ([record[1] for record in gradus_fixed_total_worker_num_throuhput], "Ownership"),
        # ([record[1] for record in tigon_fixed_total_worker_num_throuhput], "TwoPLPasha"),
    ]
    abort_rate = [
        ([record[1] for record in gradus_fixed_total_worker_num_abort_rate], "Ownership"),
        # ([record[1] for record in tigon_fixed_total_worker_num_abort_rate], "TwoPLPasha"),
    ]

    # assert len(host_num) == len(throughput[0][0]) == len(throughput[1][0])

    plot_line_chart(
        title=f"TPCC Throughput-Host Number({neworder_ratio}/{payment_ratio})(fix total worker num={total_worker_num})",
        x_values=host_num,
        y_values=throughput,
        x_label="Hosts",
        y_label="Throughput",
        output_path=output_dir,
        x_formatter=None,
        y_formatter=THROUGHPUT_FORMATTER,
    )
    plot_line_chart(
        title=f"TPCC Abort Rate-Host Number({neworder_ratio}/{payment_ratio})(fix total worker num={total_worker_num})",
        x_values=host_num,
        y_values=abort_rate,
        x_label="Hosts",
        y_label="Abort Rate",
        output_path=output_dir,
        x_formatter=None,
        y_formatter=ABORT_FORMATTER,
    )

def plot_fix_host_num_and_worker_num(
    host_num: int,
    worker_num: int,
    records: list[TPCCRecord],
    output_dir: str | os.PathLike,
):
    gradus_fixed_host_num_and_worker_num = [
        record
        for record in records
        if record.protocol == "hot_occ-cold_occ"
        and record.host_num == host_num
        and record.worker_num == worker_num
    ]
    # tigon_fixed_host_num_and_worker_num = [
    #     record
    #     for record in records
    #     if record.protocol == "TwoPLPasha"
    #     and record.host_num == host_num
    #     and record.worker_num == worker_num
    # ]

    gradus_fixed_host_num_and_worker_num.sort(key=lambda r: (r.neworder_ratio, r.payment_ratio))
    # tigon_fixed_host_num_and_worker_num.sort(key=lambda r: (r.neworder_ratio, r.payment_ratio))

    gradus_fixed_host_num_and_worker_num_throuhput = list()
    gradus_fixed_host_num_and_worker_num_abort_rate = list()
    for neworder_payment_ratio, group in groupby(
        gradus_fixed_host_num_and_worker_num, lambda r: (r.neworder_ratio, r.payment_ratio)
    ):
        throughputs, abort_rates = map(list, zip(*[(record.throughput, record.abort_rate) for record in group]))
        throughput = sum(throughputs)
        abort_rate = statistics.mean(abort_rates)

        gradus_fixed_host_num_and_worker_num_throuhput.append((neworder_payment_ratio, throughput))
        gradus_fixed_host_num_and_worker_num_abort_rate.append((neworder_payment_ratio, abort_rate))

    # tigon_fixed_host_num_and_worker_num_throuhput = list()
    # tigon_fixed_host_num_and_worker_num_abort_rate = list()
    # for neworder_payment_ratio, group in groupby(
    #     tigon_fixed_host_num_and_worker_num, lambda r: (r.neworder_ratio, r.payment_ratio)
    # ):
    #     throughputs, abort_rates = map(list, zip(*[(record.throughput, record.abort_rate) for record in group]))
    #     throughput = sum(throughputs)
    #     abort_rate = statistics.mean(abort_rates)

    #     tigon_fixed_host_num_and_worker_num_throuhput.append((neworder_payment_ratio, throughput))
    #     tigon_fixed_host_num_and_worker_num_abort_rate.append((neworder_payment_ratio, abort_rate))

    os.makedirs(output_dir, exist_ok=True)
    # assert len(gradus_fixed_host_num_and_worker_num_throuhput) == len(tigon_fixed_host_num_and_worker_num_throuhput)

    neworder_payment_ratio = [f"{record[0][0]}/{record[0][1]}" for record in gradus_fixed_host_num_and_worker_num_throuhput]
    throughput = [
        ([record[1] for record in gradus_fixed_host_num_and_worker_num_throuhput], "Ownership"),
        # ([record[1] for record in tigon_fixed_host_num_and_worker_num_throuhput], "TwoPLPasha"),
    ]
    abort_rate = [
        ([record[1] for record in gradus_fixed_host_num_and_worker_num_abort_rate], "Ownership"),
        # ([record[1] for record in tigon_fixed_host_num_and_worker_num_abort_rate], "TwoPLPasha"),
    ]

    # assert len(neworder_payment_ratio) == len(throughput[0][0]) == len(throughput[1][0])

    plot_line_chart(
        title=f"TPCC Throughput-NP Ratio Number(host num={host_num}, worker num={worker_num})",
        x_values=neworder_payment_ratio,
        y_values=throughput,
        x_label="NewOrder/Payment Ratio",
        y_label="Throughput",
        output_path=output_dir,
        x_formatter=None,
        y_formatter=THROUGHPUT_FORMATTER,
    )
    plot_line_chart(
        title=f"TPCC Abort Rate-NP Ratio Number(host num={host_num}, worker num={worker_num})",
        x_values=neworder_payment_ratio,
        y_values=abort_rate,
        x_label="NewOrder/Payment Ratio",
        y_label="Abort Rate",
        output_path=output_dir,
        x_formatter=None,
        y_formatter=ABORT_FORMATTER,
    )


def plot_remote_ratio_hotset_throughput(
    host_num: int,
    worker_num: int,
    records: list[TPCCRecord],
    output_dir: str | os.PathLike,
    hotset_sample_probability: float,
    hotset_window_ms: int,
    hotset_heap_capacity: int,
    hotset_size: int,
    hotset_sketch_width: int,
    hotset_sketch_depth: int,
    hotset_sample_decay_factor: float,
):
    def matches_hotset_config(record: TPCCRecord) -> bool:
        if hotset_window_ms is not None and record.gradus_hotset_window_ms != hotset_window_ms:
            return False
        if hotset_heap_capacity is not None and record.gradus_hotset_heap_capacity != hotset_heap_capacity:
            return False
        if hotset_size is not None and record.gradus_hotset_size != hotset_size:
            return False
        if hotset_sketch_width is not None and record.gradus_hotset_sketch_width != hotset_sketch_width:
            return False
        if hotset_sketch_depth is not None and record.gradus_hotset_sketch_depth != hotset_sketch_depth:
            return False
        if (
            hotset_sample_decay_factor is not None
            and record.gradus_hotset_sample_decay_factor != hotset_sample_decay_factor
        ):
            return False
        return True

    fixed_records = [
        record
        for record in records
        if record.protocol == "hot_occ-cold_occ" and record.host_num == host_num and record.worker_num == worker_num
        if matches_hotset_config(record)
    ]
    hotset_probabilities = sorted(
        {
            record.gradus_hotset_sample_probability
            for record in fixed_records
            if record.gradus_hotset_sample_probability > 0.0
        }
    )
    if hotset_sample_probability is None:
        if not hotset_probabilities:
            return
        hotset_sample_probability = hotset_probabilities[-1]

    def collect_throughput(sample_probability: float) -> list[tuple[tuple[int, int], float]]:
        sample_records = [
            record
            for record in fixed_records
            if record.gradus_hotset_sample_probability == sample_probability
        ]
        sample_records.sort(key=lambda r: (r.neworder_ratio, r.payment_ratio, r.host_id))

        throughputs = list()
        for remote_ratio, group in groupby(sample_records, lambda r: (r.neworder_ratio, r.payment_ratio)):
            throughputs.append((remote_ratio, sum(record.throughput for record in group)))
        return throughputs

    no_hotset_throughput = collect_throughput(0.0)
    hotset_throughput = collect_throughput(hotset_sample_probability)

    no_hotset_by_ratio = dict(no_hotset_throughput)
    hotset_by_ratio = dict(hotset_throughput)
    remote_ratios = sorted(no_hotset_by_ratio.keys() & hotset_by_ratio.keys())
    if not remote_ratios:
        return

    x_values = [f"{neworder_ratio}/{payment_ratio}" for neworder_ratio, payment_ratio in remote_ratios]
    y_values = [
        ([hotset_by_ratio[remote_ratio] for remote_ratio in remote_ratios], "Hotset"),
        ([no_hotset_by_ratio[remote_ratio] for remote_ratio in remote_ratios], "No Hotset"),
    ]

    plot_line_chart(
        title=f"TPCC Throughput-Remote Ratio(host num={host_num}, worker num={worker_num}), Hotset size={hotset_size/1024:.0f}K",
        x_values=x_values,
        y_values=y_values,
        x_label="Remote Ratio (NewOrder/Payment)",
        y_label="Throughput",
        output_path=output_dir,
        x_formatter=None,
        y_formatter=THROUGHPUT_FORMATTER,
    )


def plot_remote_ratio_hotset_size_throughput(
    host_num: int,
    worker_num: int,
    partition_num: int,
    records: list[TPCCRecord],
    output_dir: str | os.PathLike,
    hotset_sample_probability: float,
    hotset_window_ms: int,
    hotset_sketch_depth: int,
    hotset_sample_decay_factor: float,
    hotset_heap_capacities: list[int] | None = None,
):
    hotset_heap_capacity_set = set(hotset_heap_capacities) if hotset_heap_capacities is not None else None

    def matches_fixed_config(record: TPCCRecord) -> bool:
        if record.protocol != "hot_occ-cold_occ":
            return False
        if record.host_num != host_num or record.worker_num != worker_num or record.partition_num != partition_num:
            return False
        if hotset_heap_capacity_set is not None and record.gradus_hotset_heap_capacity not in hotset_heap_capacity_set:
            return False
        if record.gradus_hotset_sample_probability != hotset_sample_probability:
            return False
        if record.gradus_hotset_window_ms != hotset_window_ms:
            return False
        if record.gradus_hotset_sketch_depth != hotset_sketch_depth:
            return False
        if record.gradus_hotset_sample_decay_factor != hotset_sample_decay_factor:
            return False
        return True

    fixed_records = [record for record in records if matches_fixed_config(record)]
    if not fixed_records:
        return

    remote_ratios = sorted({(record.neworder_ratio, record.payment_ratio) for record in fixed_records})
    hotset_sizes = sorted(
        {
            record.gradus_hotset_size
            if record.gradus_hotset_size is not None
            else record.gradus_hotset_heap_capacity * record.host_num
            for record in fixed_records
        }
    )

    throughput_by_size_and_ratio = dict()
    for hotset_size in hotset_sizes:
        size_records = [
            record
            for record in fixed_records
            if (
                record.gradus_hotset_size
                if record.gradus_hotset_size is not None
                else record.gradus_hotset_heap_capacity * record.host_num
            )
            == hotset_size
        ]
        size_records.sort(key=lambda r: (r.neworder_ratio, r.payment_ratio, r.host_id))
        for remote_ratio, group in groupby(size_records, lambda r: (r.neworder_ratio, r.payment_ratio)):
            throughput_by_size_and_ratio[(hotset_size, remote_ratio)] = sum(record.throughput for record in group)

    x_values = [f"{neworder_ratio}/{payment_ratio}" for neworder_ratio, payment_ratio in remote_ratios]

    os.makedirs(output_dir, exist_ok=True)
    output_path = (
        Path(output_dir)
        / f"tpcc-throughput-remote-ratio-by-hotset-size-h{host_num}-w{worker_num}.pdf"
    )

    fig, ax = plt.subplots()
    for hotset_size in hotset_sizes:
        y_values = [
            throughput_by_size_and_ratio.get((hotset_size, remote_ratio), nan) for remote_ratio in remote_ratios
        ]
        if hotset_size == 0:
            label = "0"
        elif hotset_size % (1024 * 1024) == 0:
            label = f"{hotset_size // (1024 * 1024)}M"
        else:
            label = f"{hotset_size // 1024}K"
        ax.plot(x_values, y_values, marker="o", label=label)

    ax.set_title(f"TPCC Throughput-Remote Ratio by Hotset Size(host num={host_num}, worker num={worker_num})")
    ax.set_xlabel("Remote Ratio (NewOrder/Payment)")
    ax.set_ylabel("Throughput")
    ax.yaxis.set_major_formatter(THROUGHPUT_FORMATTER)
    ax.grid(axis="y")
    ax.legend(title="Hotset Size")
    fig.savefig(output_path)
    plt.close(fig)


if __name__ == "__main__":
    args: Args = parse_args()

    records: list[TPCCRecord] = parse_log_files(args.log_dir)

    plot_remote_ratio_hotset_size_throughput(
        host_num=8,
        worker_num=3,
        partition_num=24,
        records=records,
        output_dir=args.output_dir,
        hotset_sample_probability=0.25,
        hotset_window_ms=5000,
        hotset_sketch_depth=4,
        hotset_sample_decay_factor=0.5,
        hotset_heap_capacities=[0, 8192, 32768, 131072, 262144, 524288, 1048576],
    )
