"""Measure the first Gradus hotset pause after a controlled YCSB workload shift."""

import argparse
import csv
import re
from pathlib import Path
from time import sleep

from scripts.experiments.run.hotset_pause import VARIANTS, ycsb_args
from scripts.runners.run_ycsb import run_ycsb
from scripts.runners.utilities import clear_cxl_memory, kill_exps


LOG_DIR = Path("results/logs/ycsb_dynamic_pause_hot2pl_hotset_retry")
SUMMARY_PATH = Path("results/ycsb_dynamic_pause.csv")
KEY_NUMS = (50_000, 100_000, 200_000, 400_000)
HOTSET_SIZES = (131_072,)
SHIFT_TIME_S = 30
RUN_TIME_S = 55
STABLE_BEFORE_SHIFT_S = 10
REUSE_DIFFERENCE_RATE = 0.99
SHIFT_RE = re.compile(r"YCSB workload shifts at elapsed_ms=(?P<elapsed_ms>\d+)")
SWITCH_RE = re.compile(
    r"Gradus hotset switch: rebuild=(?P<rebuild>\d+), "
    r"rebuild_start_elapsed_ms=(?P<elapsed_ms>-?\d+), pause_us=(?P<pause_us>\d+), "
    r"old_size=(?P<old_size>\d+), new_size=(?P<new_size>\d+), "
    r"overlap_count=(?P<overlap_count>\d+), overlap_old_ratio=(?P<overlap_old_ratio>[^,]+), "
    r"overlap_new_ratio=(?P<overlap_new_ratio>[^,]+), overlap_jaccard=(?P<overlap_jaccard>[^,\s]+)"
)
COMMIT_RE = re.compile(r"Summary: average commit: (?P<commits>\d+(?:\.\d+)?)")
FAILURE_RE = re.compile(r"\b(?:Check failed|FATAL|ERROR)\b")


def summarize_variant(
    variant,
    log_dir: Path,
    host_num: int,
    partition_num: int,
    worker_num: int,
    configured_shift_time_s: int,
    stable_before_shift_s: int,
    key_num: int,
    shift_key_offset: int,
    hotset_size: int,
) -> dict:
    logs = sorted(log_dir.glob(f"*_hn{host_num}_pn{partition_num}_w{worker_num}_h*.log"))
    if len(logs) != host_num:
        raise RuntimeError(f"{log_dir}: expected {host_num} host logs, found {len(logs)}")

    shift_times = []
    first_post_switches = []
    pre_shift_counts = []
    for log in logs:
        content = log.read_text(errors="replace")
        if FAILURE_RE.search(content):
            raise RuntimeError(f"{log}: failure marker found")
        if "Coordinator exits" not in content:
            raise RuntimeError(f"{log}: missing Coordinator exits")
        commits = [float(match.group("commits")) for match in COMMIT_RE.finditer(content)]
        if not commits or max(commits) <= 0:
            raise RuntimeError(f"{log}: no positive commit summary")

        shifts = list(SHIFT_RE.finditer(content))
        if len(shifts) != 1:
            raise RuntimeError(f"{log}: expected one workload shift, found {len(shifts)}")
        shift_elapsed = int(shifts[0].group("elapsed_ms"))
        switches = []
        for match in SWITCH_RE.finditer(content):
            switch = {
                "rebuild": int(match.group("rebuild")),
                "elapsed_ms": int(match.group("elapsed_ms")),
                "pause_us": int(match.group("pause_us")),
                "old_size": int(match.group("old_size")),
                "new_size": int(match.group("new_size")),
                "overlap_count": int(match.group("overlap_count")),
                "overlap_old_ratio": float(match.group("overlap_old_ratio")),
                "overlap_new_ratio": float(match.group("overlap_new_ratio")),
                "overlap_jaccard": float(match.group("overlap_jaccard")),
            }
            switch["changed_new_ratio"] = 1.0 - switch["overlap_new_ratio"]
            switches.append(switch)
        if not switches:
            raise RuntimeError(f"{log}: no Gradus hotset switch records")
        before = [switch for switch in switches if switch["elapsed_ms"] >= 0 and switch["elapsed_ms"] < shift_elapsed]
        post = [switch for switch in switches if switch["elapsed_ms"] >= shift_elapsed]
        if not post:
            raise RuntimeError(f"{log}: no hotset switch after workload shift at {shift_elapsed} ms")
        if before and shift_elapsed - before[-1]["elapsed_ms"] < stable_before_shift_s * 1000:
            raise RuntimeError(f"{log}: hotset was not stable for {stable_before_shift_s}s before shift")
        shift_times.append(shift_elapsed)
        first_post_switches.append(post[0])
        pre_shift_counts.append(len(before))

    pauses = [switch["pause_us"] for switch in first_post_switches]
    return {
        "variant": variant.slug,
        "precompute_before_pause": variant.precompute_before_pause,
        "key_num": key_num,
        "partition_num": partition_num,
        "total_key_num": key_num * partition_num,
        "shift_key_offset": shift_key_offset,
        "shift_fraction": shift_key_offset / key_num,
        "hotset_size_records": hotset_size,
        "configured_shift_time_s": configured_shift_time_s,
        "host_num": host_num,
        "shift_elapsed_ms": sum(shift_times) / len(shift_times),
        "first_post_switch_elapsed_ms": sum(switch["elapsed_ms"] for switch in first_post_switches) / len(pauses),
        "pre_shift_mean_rebuild_count": sum(pre_shift_counts) / len(pre_shift_counts),
        "first_post_switch_mean_pause_us": sum(pauses) / len(pauses),
        "first_post_switch_max_pause_us": max(pauses),
        "first_post_switch_min_pause_us": min(pauses),
        "first_post_switch_rebuild_numbers": ",".join(str(switch["rebuild"]) for switch in first_post_switches),
        "first_post_switch_mean_old_coverage": sum(
            switch["overlap_old_ratio"] for switch in first_post_switches
        )
        / len(first_post_switches),
        "first_post_switch_mean_new_coverage": sum(
            switch["overlap_new_ratio"] for switch in first_post_switches
        )
        / len(first_post_switches),
        "first_post_switch_mean_changed_new_ratio": sum(
            switch["changed_new_ratio"] for switch in first_post_switches
        )
        / len(first_post_switches),
        "first_post_switch_mean_jaccard": sum(
            switch["overlap_jaccard"] for switch in first_post_switches
        )
        / len(first_post_switches),
    }


def write_rows(rows: list[dict], output: Path) -> None:
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", newline="") as output_file:
        writer = csv.DictWriter(output_file, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    print(f"Wrote {output}")


def run(
    key_nums: tuple[int, ...],
    hotset_sizes: tuple[int, ...],
    short: bool,
    dry_run: bool,
    output: Path,
    shift_time_s: int = SHIFT_TIME_S,
    run_time_s: int = RUN_TIME_S,
    reuse_difference_rate: float = REUSE_DIFFERENCE_RATE,
    stable_before_shift_s: int = STABLE_BEFORE_SHIFT_S,
    shift_offsets: tuple[int, ...] | None = None,
) -> None:
    rows = []
    for key_num in key_nums:
        offsets = shift_offsets or (key_num // 2,)
        if any(offset < 1 or offset >= key_num for offset in offsets):
            raise ValueError(f"shift offsets must be between 1 and key_num - 1 (key_num={key_num})")
        for shift_key_offset in offsets:
            for hotset_size in hotset_sizes:
                for variant in VARIANTS:
                    args = ycsb_args(key_num, variant, short)
                    args.update(
                        time_to_run=14 if short else run_time_s,
                        time_to_warmup=0,
                        gradus_hotset_size=hotset_size,
                        gradus_hotset_window_ms=1000,
                        gradus_hotset_reuse_difference_rate=reuse_difference_rate,
                        ycsb_workload_shift_time_s=6 if short else shift_time_s,
                        ycsb_workload_shift_key_offset=shift_key_offset,
                    )
                    log_dir = (
                        LOG_DIR
                        / f"keys-{key_num}"
                        / f"hotset-{hotset_size}"
                        / f"shift-{shift_key_offset}"
                        / variant.slug
                    )
                    args["log_dir"] = str(log_dir)
                    print(
                        f"keys={key_num}, hotset_size={hotset_size}, variant={variant.slug}, "
                        f"shift_at={args['ycsb_workload_shift_time_s']}s, "
                        f"shift_offset={shift_key_offset} ({shift_key_offset / key_num:.4f} of key space)"
                    )
                    if dry_run:
                        print(args)
                        continue
                    kill_exps()
                    clear_cxl_memory()
                    sleep(3)
                    run_ycsb(**args)
                    rows.append(
                        summarize_variant(
                            variant,
                            log_dir,
                            args["host_num"],
                            args["partition_num"],
                            args["worker_num"],
                            args["ycsb_workload_shift_time_s"],
                            0 if short else stable_before_shift_s,
                            key_num,
                            shift_key_offset,
                            hotset_size,
                        )
                    )
                    write_rows(rows, output)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--key", action="append", type=int, dest="key_nums")
    parser.add_argument("--hotset-size", action="append", type=int, dest="hotset_sizes")
    parser.add_argument("--short", action="store_true", help="use a short smoke run with a 6s shift")
    parser.add_argument("--shift-time", type=int, default=SHIFT_TIME_S)
    parser.add_argument("--run-time", type=int, default=RUN_TIME_S)
    parser.add_argument("--reuse-difference-rate", type=float, default=REUSE_DIFFERENCE_RATE)
    parser.add_argument("--stable-before-shift", type=int, default=STABLE_BEFORE_SHIFT_S)
    parser.add_argument(
        "--shift-offset",
        type=int,
        action="append",
        dest="shift_offsets",
        help="cyclic key-space offset; repeat to run multiple drift amplitudes",
    )
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--output", type=Path, default=SUMMARY_PATH)
    args = parser.parse_args()
    key_nums = tuple(args.key_nums) if args.key_nums else KEY_NUMS
    if any(key_num < 2 for key_num in key_nums):
        parser.error("--key must be at least 2")
    hotset_sizes = tuple(args.hotset_sizes) if args.hotset_sizes else HOTSET_SIZES
    if any(hotset_size < 1 or hotset_size % 8 != 0 for hotset_size in hotset_sizes):
        parser.error("--hotset-size must be positive and divisible by 8 hosts")
    if args.shift_time < 1 or args.run_time <= args.shift_time:
        parser.error("--run-time must be greater than positive --shift-time")
    if not 0 <= args.reuse_difference_rate <= 1:
        parser.error("--reuse-difference-rate must be between 0 and 1")
    if args.stable_before_shift < 0:
        parser.error("--stable-before-shift must be non-negative")
    shift_offsets = tuple(args.shift_offsets) if args.shift_offsets else None
    if shift_offsets and any(offset < 1 for offset in shift_offsets):
        parser.error("--shift-offset must be positive")
    run(
        key_nums,
        hotset_sizes,
        args.short,
        args.dry_run,
        args.output,
        args.shift_time,
        args.run_time,
        args.reuse_difference_rate,
        args.stable_before_shift,
        shift_offsets,
    )


if __name__ == "__main__":
    main()
