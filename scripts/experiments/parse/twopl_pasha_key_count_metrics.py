"""Parse the fixed-HCR TwoPLPasha YCSB key-count sweep."""

import argparse
import csv
import math
import re
from collections import defaultdict
from pathlib import Path

from scripts.common import make_tpcc_logfile_name_template, make_ycsb_logfile_name_template
from scripts.experiments.run.twopl_pasha_key_count_metrics import HCR_SIZE_BYTES, WORKLOADS, YCSB_KEY_COUNTS, configurations


MESSAGE_RATE_RE = re.compile(r"received_messages_per_second:\s*(?P<value>[^\s,]+)")
THROUGHPUT_RE = re.compile(r"average commit:\s*(?P<value>[^\s,]+)")
CXL_TABLE_RE = re.compile(
    r"cxl_table_lookups:\s*(?P<lookups>\d+),\s*cxl_table_hits:\s*(?P<hits>\d+)\s*"
    r"\((?P<rate>[^\s,%]+)%\)"
)
INVALID_MARKERS = ("Check failed", "FATAL", "ERROR")


def expected_paths(*, short: bool, workloads: set[str] | None,
                   key_counts: set[int] | None, repeat_count: int):
    for repeat in range(1, repeat_count + 1):
        for workload, key_count, args in configurations(
            short=short, workloads=workloads, key_counts=key_counts,
            repeat=repeat, repeat_count=repeat_count
        ):
            common_keys = [
                "protocol", "host_num", "partition_num", "worker_num", "query_type",
                "gradus_hotset_sample_probability", "gradus_hotset_window_ms",
                "gradus_hotset_heap_capacity", "gradus_hotset_size", "gradus_hotset_sketch_width",
                "gradus_hotset_sketch_depth", "gradus_hotset_sample_decay_shift",
            ]
            if workload == "tpcc":
                keys = common_keys + ["neworder_remote_ratio", "payment_remote_ratio"]
                template = make_tpcc_logfile_name_template(**{key: args[key] for key in keys})
            else:
                keys = common_keys + ["read_only_ratio", "read_write_ratio", "cross_ratio", "zipf_theta", "num_key"]
                template = make_ycsb_logfile_name_template(**{key: args[key] for key in keys})
            for host_id in range(args["host_num"]):
                yield {
                    "repeat": repeat,
                    "workload": workload,
                    "key_count": key_count,
                    "hcr_size_bytes": HCR_SIZE_BYTES,
                    "host_id": host_id,
                }, Path(args["log_dir"]) / template.substitute(host_id=host_id)


def parse_host(path: Path) -> dict | None:
    if not path.is_file():
        return None
    text = path.read_text(errors="ignore")
    if "Coordinator exits" not in text or any(marker in text for marker in INVALID_MARKERS):
        return None
    summary = next((line for line in reversed(text.splitlines()) if "Summary:" in line), None)
    if summary is None:
        return None
    message_match = MESSAGE_RATE_RE.search(summary)
    throughput_match = THROUGHPUT_RE.search(summary)
    cxl_match = CXL_TABLE_RE.search(summary)
    if message_match is None or throughput_match is None or cxl_match is None:
        return None
    message_rate = float(message_match.group("value"))
    throughput = float(throughput_match.group("value"))
    lookups = int(cxl_match.group("lookups"))
    hits = int(cxl_match.group("hits"))
    if not math.isfinite(message_rate) or not math.isfinite(throughput) or throughput <= 0 or hits > lookups:
        return None
    return {
        "received_messages_per_second": message_rate,
        "cxl_table_lookups": lookups,
        "cxl_table_hits": hits,
        "cxl_table_hit_rate": 0.0 if lookups == 0 else 100.0 * hits / lookups,
    }


def write_csv(rows: list[dict], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = sorted({field for row in rows for field in row})
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def aggregate_runs(host_rows: list[dict], expected: list[tuple[dict, Path]]) -> list[dict]:
    groups = defaultdict(list)
    for row in host_rows:
        groups[(row["repeat"], row["workload"], row["key_count"])].append(row)
    keys = sorted({(meta["repeat"], meta["workload"], meta["key_count"]) for meta, _ in expected})
    output = []
    for repeat, workload, key_count in keys:
        group = groups[(repeat, workload, key_count)]
        lookups = sum(row["cxl_table_lookups"] for row in group)
        hits = sum(row["cxl_table_hits"] for row in group)
        output.append({
            "repeat": repeat,
            "workload": workload,
            "key_count": key_count,
            "hcr_size_bytes": HCR_SIZE_BYTES,
            "received_messages_per_second": sum(row["received_messages_per_second"] for row in group),
            "cxl_table_lookups": lookups,
            "cxl_table_hits": hits,
            "cxl_table_hit_rate": 0.0 if lookups == 0 else 100.0 * hits / lookups,
            "observed_host_count": len(group),
            "expected_host_count": 8,
            "complete": len(group) == 8,
        })
    return output


def aggregate_repeats(run_rows: list[dict], repeat_count: int) -> list[dict]:
    groups = defaultdict(list)
    for row in run_rows:
        groups[(row["workload"], row["key_count"])].append(row)
    output = []
    for (workload, key_count), group in sorted(groups.items(), key=lambda item: (item[0][0], item[0][1] or 0)):
        complete = [row for row in group if row["complete"]]
        result = {
            "workload": workload,
            "key_count": key_count,
            "hcr_size_bytes": HCR_SIZE_BYTES,
            "observed_repeat_count": len(complete),
            "expected_repeat_count": repeat_count,
            "complete": len(complete) == repeat_count,
        }
        for metric in ("received_messages_per_second", "cxl_table_hit_rate"):
            values = [row[metric] for row in complete]
            if values:
                mean = sum(values) / len(values)
                result[metric] = mean
                result[f"{metric}_stddev"] = math.sqrt(
                    sum((value - mean) ** 2 for value in values) / len(values)
                )
        output.append(result)
    return output


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, default=Path("results/parsed/twopl_pasha_key_count_metrics"))
    parser.add_argument("--repeat-count", type=int, default=1)
    parser.add_argument("--short", action="store_true")
    parser.add_argument("--workload", action="append", choices=WORKLOADS)
    parser.add_argument("--key-count", action="append", type=int, choices=YCSB_KEY_COUNTS)
    args = parser.parse_args()
    selected_key_counts = set(args.key_count) if args.key_count else None
    selected_workloads = set(args.workload) if args.workload else None
    expected = list(expected_paths(
        short=args.short,
        workloads=selected_workloads,
        key_counts=selected_key_counts,
        repeat_count=args.repeat_count,
    ))
    host_rows = []
    for meta, path in expected:
        metrics = parse_host(path)
        if metrics is not None:
            host_rows.append(meta | metrics | {"log_path": str(path)})
    runs = aggregate_runs(host_rows, expected)
    write_csv(host_rows, args.output_dir / "twopl_pasha_key_count_metrics_hosts.csv")
    write_csv(runs, args.output_dir / "twopl_pasha_key_count_metrics_runs.csv")
    write_csv(aggregate_repeats(runs, args.repeat_count), args.output_dir / "twopl_pasha_key_count_metrics.csv")
    print(f"parsed {len(host_rows)}/{len(expected)} valid host logs into {args.output_dir}")


if __name__ == "__main__":
    main()
