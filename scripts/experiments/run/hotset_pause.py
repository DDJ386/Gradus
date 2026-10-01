"""Compare Gradus hotset-switch pauses with and without pre-pause preparation."""

import argparse
import csv
import re
import statistics
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from time import sleep

from scripts.runners.run_ycsb import run_ycsb
from scripts.runners.utilities import clear_cxl_memory, kill_exps


EXPERIMENT_LOG_DIR = Path("results/logs/hotset_pause")
SUMMARY_PATH = Path("results/hotset_pause.csv")
KEY_NUMBERS = (50_000, 100_000, 200_000, 400_000)
PAUSE_RE = re.compile(r"total pause time: (?P<pause_us>\d+) us, pause count: (?P<count>\d+)")
COMMIT_RE = re.compile(r"Summary: average commit: (?P<commits>\d+(?:\.\d+)?)")
FAILURE_RE = re.compile(r"\b(?:Check failed|FATAL|ERROR)\b")


@dataclass(frozen=True)
class Variant:
    slug: str
    precompute_before_pause: bool


VARIANTS = (Variant("precompute", True), Variant("pause_all", False))


def ycsb_args(key_num: int, variant: Variant, short: bool) -> dict:
    return {
        "host_num": 8,
        "worker_num": 3,
        "partition_num": 24,
        "log_path": "",
        "wal_group_commit_time": 0,
        "wal_group_commit_size": 0,
        "time_to_run": 8 if short else 60,
        "time_to_warmup": 3 if short else 15,
        "time_to_cooldown": 0,
        "cxl_worker_group_size": 3,
        "cxl_trans_entry_size": 512,
        "cxl_trans_entry_num": 1024,
        "hw_cc_budget": 40 * 1024 * 1024,
        "pasha_move_out_budget_mode": "records",
        "pasha_record_budget": 131_072,
        "protocol": "hot_2pl-cold_2pl",
        "query_type": "rmw",
        "read_only_ratio": 0,
        "read_write_ratio": 50,
        "cross_ratio": 90,
        "zipf_theta": 0.99,
        "num_key": key_num,
        "gradus_hotset_sample_probability": 1.0,
        "gradus_hotset_window_ms": 1000,
        "gradus_hotset_heap_capacity": 131_072,
        "gradus_hotset_size": 131_072,
        "gradus_hotset_sample_ring_capacity": 1_048_576,
        "gradus_hotset_sketch_width": 262_144,
        "gradus_hotset_sketch_depth": 8,
        "gradus_hotset_sample_decay_shift": 1,
        "gradus_hotset_reuse_difference_rate": 0.0,
        "gradus_hotset_precompute_before_pause": variant.precompute_before_pause,
        "debug": False,
    }


def summarize_one(
    repeat: int, key_num: int, variant: Variant, log_dir: Path, host_num: int, partition_num: int, worker_num: int
) -> dict:
    logs = sorted(log_dir.glob(f"*_hn{host_num}_pn{partition_num}_w{worker_num}_h*.log"))
    if len(logs) != host_num:
        raise RuntimeError(f"{log_dir}: expected {host_num} host logs, found {len(logs)}")

    pause_times = []
    pause_counts = []
    for log in logs:
        content = log.read_text(errors="replace")
        if FAILURE_RE.search(content):
            raise RuntimeError(f"{log}: failure marker found")
        if "Coordinator exits" not in content:
            raise RuntimeError(f"{log}: missing Coordinator exits")
        commits = [float(match.group("commits")) for match in COMMIT_RE.finditer(content)]
        if not commits or max(commits) <= 0:
            raise RuntimeError(f"{log}: no positive commit summary")
        pause_matches = list(PAUSE_RE.finditer(content))
        if len(pause_matches) != 1:
            raise RuntimeError(f"{log}: expected one pause summary, found {len(pause_matches)}")
        pause_times.append(int(pause_matches[0].group("pause_us")))
        pause_counts.append(int(pause_matches[0].group("count")))

    return {
        "repeat": repeat,
        "key_num": key_num,
        "variant": variant.slug,
        "precompute_before_pause": variant.precompute_before_pause,
        "host_num": host_num,
        "sum_host_pause_us": sum(pause_times),
        "mean_host_pause_us": sum(pause_times) / len(pause_times),
        "max_host_pause_us": max(pause_times),
        "sum_host_pause_count": sum(pause_counts),
        "mean_host_pause_count": sum(pause_counts) / len(pause_counts),
        "mean_pause_per_rebuild_us": sum(pause_times) / sum(pause_counts),
    }


def write_summary(rows: list[dict], output: Path) -> None:
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", newline="") as summary_file:
        writer = csv.DictWriter(summary_file, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    print(f"Wrote {output}")


def write_aggregate(rows: list[dict], output: Path) -> None:
    groups = defaultdict(list)
    for row in rows:
        groups[(row["key_num"], row["variant"])].append(row)

    aggregate_rows = []
    for key_num in sorted({key_num for key_num, _ in groups}):
        precompute = groups.get((key_num, "precompute"), [])
        pause_all = groups.get((key_num, "pause_all"), [])
        if not precompute or len(precompute) != len(pause_all):
            continue
        precompute_total = [row["mean_host_pause_us"] for row in precompute]
        pause_all_total = [row["mean_host_pause_us"] for row in pause_all]
        precompute_per_rebuild = [row["mean_pause_per_rebuild_us"] for row in precompute]
        pause_all_per_rebuild = [row["mean_pause_per_rebuild_us"] for row in pause_all]
        aggregate_rows.append(
            {
                "key_num": key_num,
                "repeat_count": len(precompute),
                "precompute_total_pause_us": statistics.mean(precompute_total),
                "precompute_total_pause_sd_us": statistics.stdev(precompute_total) if len(precompute) > 1 else 0,
                "pause_all_total_pause_us": statistics.mean(pause_all_total),
                "pause_all_total_pause_sd_us": statistics.stdev(pause_all_total) if len(pause_all) > 1 else 0,
                "total_pause_reduction_percent": 100
                * (1 - statistics.mean(precompute_total) / statistics.mean(pause_all_total)),
                "precompute_mean_rebuild_count": statistics.mean(
                    row["mean_host_pause_count"] for row in precompute
                ),
                "pause_all_mean_rebuild_count": statistics.mean(row["mean_host_pause_count"] for row in pause_all),
                "precompute_pause_per_rebuild_us": statistics.mean(precompute_per_rebuild),
                "pause_all_pause_per_rebuild_us": statistics.mean(pause_all_per_rebuild),
                "pause_per_rebuild_reduction_percent": 100
                * (1 - statistics.mean(precompute_per_rebuild) / statistics.mean(pause_all_per_rebuild)),
            }
        )

    if not aggregate_rows:
        return
    aggregate_output = output.with_name(f"{output.stem}_aggregate{output.suffix}")
    with aggregate_output.open("w", newline="") as aggregate_file:
        writer = csv.DictWriter(aggregate_file, fieldnames=list(aggregate_rows[0]))
        writer.writeheader()
        writer.writerows(aggregate_rows)
    print(f"Wrote {aggregate_output}")


def run(repeat_count: int, key_numbers: tuple[int, ...], short: bool, dry_run: bool, output: Path) -> None:
    rows = []
    for repeat in range(1, repeat_count + 1):
        for key_num in key_numbers:
            variants = VARIANTS if repeat % 2 == 1 else tuple(reversed(VARIANTS))
            for variant in variants:
                log_dir = EXPERIMENT_LOG_DIR / f"repeat-{repeat:03d}" / variant.slug / f"keys-{key_num}"
                args = ycsb_args(key_num, variant, short)
                args["log_dir"] = str(log_dir)
                print(f"[{repeat}/{repeat_count}] keys={key_num} variant={variant.slug}")
                if dry_run:
                    print(args)
                    continue
                kill_exps()
                clear_cxl_memory()
                sleep(3)
                run_ycsb(**args)
                rows.append(
                    summarize_one(
                        repeat,
                        key_num,
                        variant,
                        log_dir,
                        args["host_num"],
                        args["partition_num"],
                        args["worker_num"],
                    )
                )
                write_summary(rows, output)
    if rows:
        write_aggregate(rows, output)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repeat-count", type=int, default=3)
    parser.add_argument("--key", action="append", type=int, dest="key_numbers")
    parser.add_argument("--short", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--output", type=Path, default=SUMMARY_PATH)
    args = parser.parse_args()
    if args.repeat_count < 1:
        parser.error("--repeat-count must be positive")
    key_numbers = tuple(args.key_numbers) if args.key_numbers else KEY_NUMBERS
    if any(key_num < 1 for key_num in key_numbers):
        parser.error("--key must be positive")
    run(args.repeat_count, key_numbers, args.short, args.dry_run, args.output)


if __name__ == "__main__":
    main()
