"""Compare Gradus hotset-switch pauses while sweeping the hotset size."""

import argparse
import csv
import statistics
from collections import defaultdict
from pathlib import Path
from time import sleep

from scripts.experiments.run.hotset_pause import VARIANTS, summarize_one, ycsb_args
from scripts.runners.run_ycsb import run_ycsb
from scripts.runners.utilities import clear_cxl_memory, kill_exps


EXPERIMENT_LOG_DIR = Path("results/logs/hotset_pause_size")
SUMMARY_PATH = Path("results/hotset_pause_size.csv")
HOTSET_SIZES = (32_768, 65_536, 131_072, 262_144)
DEFAULT_KEY_NUM = 400_000


def write_rows(rows: list[dict], output: Path) -> None:
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", newline="") as output_file:
        writer = csv.DictWriter(output_file, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    print(f"Wrote {output}")


def write_aggregate(rows: list[dict], output: Path) -> None:
    groups = defaultdict(list)
    for row in rows:
        groups[(row["hotset_size"], row["variant"])].append(row)

    aggregate_rows = []
    for hotset_size in sorted({hotset_size for hotset_size, _ in groups}):
        precompute = groups.get((hotset_size, "precompute"), [])
        pause_all = groups.get((hotset_size, "pause_all"), [])
        if not precompute or len(precompute) != len(pause_all):
            continue
        precompute_total = [row["mean_host_pause_us"] for row in precompute]
        pause_all_total = [row["mean_host_pause_us"] for row in pause_all]
        precompute_per_rebuild = [row["mean_pause_per_rebuild_us"] for row in precompute]
        pause_all_per_rebuild = [row["mean_pause_per_rebuild_us"] for row in pause_all]
        aggregate_rows.append(
            {
                "hotset_size": hotset_size,
                "key_num": precompute[0]["key_num"],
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
    write_rows(aggregate_rows, aggregate_output)


def run(
    repeat_count: int,
    hotset_sizes: tuple[int, ...],
    key_num: int,
    short: bool,
    dry_run: bool,
    output: Path,
) -> None:
    rows = []
    for repeat in range(1, repeat_count + 1):
        for hotset_size in hotset_sizes:
            variants = VARIANTS if repeat % 2 == 1 else tuple(reversed(VARIANTS))
            for variant in variants:
                log_dir = (
                    EXPERIMENT_LOG_DIR
                    / f"repeat-{repeat:03d}"
                    / variant.slug
                    / f"hotset-{hotset_size}"
                )
                args = ycsb_args(key_num, variant, short)
                args["gradus_hotset_size"] = hotset_size
                args["log_dir"] = str(log_dir)
                print(
                    f"[{repeat}/{repeat_count}] hotset_size={hotset_size} "
                    f"keys={key_num} variant={variant.slug}"
                )
                if dry_run:
                    print(args)
                    continue
                kill_exps()
                clear_cxl_memory()
                sleep(3)
                run_ycsb(**args)
                row = summarize_one(
                    repeat,
                    key_num,
                    variant,
                    log_dir,
                    args["host_num"],
                    args["partition_num"],
                    args["worker_num"],
                )
                row["hotset_size"] = hotset_size
                rows.append(row)
                write_rows(rows, output)
    if rows:
        write_aggregate(rows, output)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repeat-count", type=int, default=3)
    parser.add_argument("--hotset-size", action="append", type=int, dest="hotset_sizes")
    parser.add_argument("--key", type=int, default=DEFAULT_KEY_NUM)
    parser.add_argument("--short", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--output", type=Path, default=SUMMARY_PATH)
    args = parser.parse_args()
    if args.repeat_count < 1:
        parser.error("--repeat-count must be positive")
    if args.key < 1:
        parser.error("--key must be positive")
    hotset_sizes = tuple(args.hotset_sizes) if args.hotset_sizes else HOTSET_SIZES
    if any(hotset_size < 1 or hotset_size % 8 != 0 for hotset_size in hotset_sizes):
        parser.error("--hotset-size must be positive and divisible by 8 hosts")
    run(args.repeat_count, hotset_sizes, args.key, args.short, args.dry_run, args.output)


if __name__ == "__main__":
    main()
