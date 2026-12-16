"""Compare Gradus SWCC variants and Tigon under matched YCSB configurations."""
import argparse
import csv
import mmap
import os
import shutil
import subprocess
import time
from datetime import datetime
from pathlib import Path
import re
from statistics import median

from .run import BASE_YCSB_ARGS, YCSB_MATRIX, iter_experiment_configs, run_ycsb


def inspect(directory, hosts, seconds, mode, warmup_seconds, cooldown_seconds=0):
    logs = sorted(directory.glob('*.log'))
    if len(logs) != hosts:
        raise RuntimeError(f'{directory} has {len(logs)} logs')
    total = 0
    for path in logs:
        log = path.read_text()
        ticks = re.findall(r'\] commit: (\d+) abort: (\d+) \(([^)]+)\)', log)
        summary = re.search(r'Summary: average commit: ([\d.e+]+)', log)
        measured_ticks = ticks[warmup_seconds:seconds - cooldown_seconds]
        longest_zero_streak = 0
        zero_streak = 0
        for tick in measured_ticks:
            if int(tick[0]) == 0:
                zero_streak += 1
                longest_zero_streak = max(longest_zero_streak, zero_streak)
            else:
                zero_streak = 0
        if ((mode is not None and f'Gradus SWCC mode={mode}' not in log) or 'Coordinator exits' not in log
                or re.search('Check failed|FATAL|ERROR', log) or not summary
                or len(ticks) < seconds or not measured_ticks
                or all(int(t[0]) == 0 for t in measured_ticks) or longest_zero_streak >= 3):
            raise RuntimeError(f'Unhealthy host log {path}')
        total += float(summary[1])
    return total


def check_mapping(device, length):
    # Probe the three cxlalloc size classes before spending time on the original runs.
    if not Path(device).is_char_device():
        raise ValueError('Expected a dedicated UC character device')
    with open(device, 'r+b', buffering=0) as f, mmap.mmap(f.fileno(), length) as a, mmap.mmap(f.fileno(), length) as b:
        for index in range(3):
            offset = (index << 35) + 32768
            old = a[offset]
            try:
                a[offset] = old ^ 255
                if b[offset] != old ^ 255:
                    raise RuntimeError(f'Device does not share offset {offset}')
            finally:
                a[offset] = old
    print('Shared mapping probe passed at 0, 32 and 64 GiB plus 32 KiB')


# Backend, DRAM hotset processing, deferred cold writeback.
MODES = {
    'original': ('baseline', False, False, 'malloc'),
    'copy': ('copy', False, False, 'malloc'),
    'copy-local': ('copy', True, False, 'malloc'),
    'copy-opt': ('copy', True, True, 'malloc'),
    'copy-arena': ('copy', False, False, 'arena'),
    'copy-local-arena': ('copy', True, False, 'arena'),
    'copy-opt-arena': ('copy', True, True, 'arena'),
    'flush': ('flush', False, False, 'malloc'),
    'uc': ('uc', False, False, 'malloc'),
    'uc-local': ('uc', True, False, 'malloc'),
    'uc-opt': ('uc', True, True, 'malloc'),
    'uc-arena': ('uc', False, False, 'arena'),
    'uc-local-arena': ('uc', True, False, 'arena'),
    'uc-opt-arena': ('uc', True, True, 'arena'),
    'wc-opt': ('wc', True, True, 'malloc'),
    'wc-opt-arena': ('wc', True, True, 'arena'),
    'tigon': ('tigon', False, False, 'malloc'),
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, default=Path('results/logs/ycsb') / datetime.now().strftime('swcc-%Y%m%d-%H%M%S'))
    parser.add_argument('--rounds', type=int, default=3)
    parser.add_argument('--modes', nargs='+', choices=MODES,
                        default=['original', 'uc', 'uc-local', 'uc-opt', 'wc-opt'])
    parser.add_argument('--module', type=Path, help='freshly built gradus_uc.ko for managed UC/WC runs')
    parser.add_argument('--device', default='')
    parser.add_argument('--bytes', type=int, default=0)
    parser.add_argument('--hotset-window-ms', type=int, default=2000,
                        help='Gradus hotset rebuild interval in milliseconds')
    parser.add_argument('--run-seconds', type=int, default=15,
                        help='Total benchmark duration per workload, including warmup')
    parser.add_argument('--warmup-seconds', type=int, default=5,
                        help='Warmup duration per workload')
    parser.add_argument('--hcr-size-mib', type=int, default=30,
                        help='HCR budget in MiB, shared by Gradus and Tigon')
    args = parser.parse_args()
    if args.rounds < 1:
        parser.error('--rounds must be positive')
    if args.hotset_window_ms < 0 or args.run_seconds < 1 or args.warmup_seconds < 0:
        parser.error('hotset window and warmup must be nonnegative, and run duration must be positive')
    if args.warmup_seconds >= args.run_seconds:
        parser.error('--run-seconds is total duration and must exceed --warmup-seconds')
    if args.hcr_size_mib < 1:
        parser.error('--hcr-size-mib must be positive')
    devices = {MODES[m][0] for m in args.modes} & {'uc', 'wc'}
    if args.module:
        if not args.module.is_file() or args.module.name != 'gradus_uc.ko':
            parser.error('Expected gradus_uc.ko')
        args.device = '/dev/gradus_uc'
        args.bytes = 96 << 30
    elif devices:
        if len(devices) != 1:
            parser.error('Use the shell runner for both UC and WC')
        if not args.device or args.bytes < 96 << 30:
            parser.error('Use scripts/run_gradus_uc.sh to prepare the sparse UC device')
        check_mapping(args.device, args.bytes)
    if (args.output / 'trials.csv').exists():
        parser.error('Choose a fresh output directory')
    args.output.mkdir(parents=True, exist_ok=True)
    print(f'Results in {args.output.resolve()}', flush=True)
    config = next(iter_experiment_configs(BASE_YCSB_ARGS, YCSB_MATRIX))
    hcr_bytes = args.hcr_size_mib * 1024 * 1024
    gradus_hotset_size = hcr_bytes // 8
    if gradus_hotset_size % 8:
        parser.error('HCR-derived Gradus hotset size must be divisible by host count')
    config.update(protocol='hot_2pl-cold_2pl', host_num=8, worker_num=3, partition_num=24,
                  num_key=100000, cross_ratio=100, zipf_theta=0.99,
                  time_to_run=args.run_seconds, time_to_warmup=args.warmup_seconds,
                  hw_cc_budget=hcr_bytes, pasha_move_out_budget_mode='bytes', pasha_record_budget=1,
                  gradus_hotset_window_ms=args.hotset_window_ms, gradus_hotset_sample_probability=0.5,
                  gradus_hotset_heap_capacity=1048576,
                  gradus_hotset_size=gradus_hotset_size,
                  gradus_hotset_sketch_width=2097152,
                  gradus_promotion_sample_probability=0.0)
    results = {}
    # Load one memory type at a time. Never alias UC and WC on the same pages.
    for trial in range(args.rounds):
        order = args.modes if trial % 2 == 0 else list(reversed(args.modes))
        for mode in order:
            kind = MODES[mode][0]
            managed = args.module and kind in devices
            if managed:
                subprocess.run(['sudo', 'insmod', str(args.module), 'size_mb=8192', 'node=2',
                                f'wc={int(kind == "wc")}'], check=True)
            try:
                if managed:
                    actual = Path('/sys/module/gradus_uc/parameters/wc').read_text().strip()
                    if actual != ('Y' if kind == 'wc' else 'N'):
                        raise RuntimeError(f'Unexpected module WC parameter {actual}')
                    if shutil.which('udevadm'):
                        subprocess.run(['udevadm', 'settle'], check=True)
                    subprocess.run(['sudo', 'chown', str(os.getuid()), args.device], check=True)
                    check_mapping(args.device, args.bytes)
                for ratio in [50, 100]:
                    directory = args.output / f'read{ratio}/{trial}-{mode}'
                    directory.mkdir(parents=True, exist_ok=False)
                    backend, local, delayed, allocator = MODES[mode]
                    if mode == 'tigon':
                        config['protocol'] = 'TwoPLPasha'
                        flags = []
                    else:
                        config['protocol'] = 'hot_2pl-cold_2pl'
                        flags = [f'--gradus_swcc={backend}', f'--gradus_local_rebuild={int(local)}',
                                 f'--gradus_cold_writeback={int(delayed)}',
                                 f'--gradus_replica_allocator={allocator}']
                    if backend in devices:
                        flags += [f'--gradus_uc_device={args.device}', f'--gradus_uc_bytes={args.bytes}']
                    # This runner owns the cxl_pod heap. Never kill unrelated experiments.
                    busy = subprocess.run(['pgrep', '-x', 'bench_(ycsb|tpcc|smallbank|tatp)'])
                    if busy.returncode != 1:
                        raise RuntimeError('Cannot establish exclusive use of cxl_pod')
                    for file in Path('/dev/shm').glob('cxl_pod-*'):
                        file.unlink()
                    time.sleep(3)
                    run_ycsb(**dict(config, read_write_ratio=ratio, log_dir=str(directory), extra_args=flags))
                    expected_mode = (None if mode == 'tigon' else
                                     f'{backend} replica_allocator={allocator} local_rebuild={int(local)} cold_writeback={int(delayed)}')
                    tps = inspect(directory, config['host_num'], config['time_to_run'], expected_mode,
                                  config['time_to_warmup'], config['time_to_cooldown'])
                    pauses = [int(us) / 1000 for log in directory.glob('*.log')
                              for us in re.findall(r'pause_us=([0-9]+)', log.read_text())]
                    pause = round(sum(pauses) / len(pauses), 2) if pauses else 0
                    print(directory, tps, 'TPS, mean pause (ms)', pause, flush=True)
                    results.setdefault((ratio, mode), []).append(tps)
                    with (args.output / 'trials.csv').open('a') as out:
                        writer = csv.writer(out)
                        if out.tell() == 0:
                            writer.writerow(['read_pct', 'mode', 'trial', 'tps', 'mean_pause_ms', 'replica_allocator'])
                        writer.writerow([ratio, mode, trial, round(tps, 1), pause, allocator])
            finally:
                if managed:
                    subprocess.run(['sudo', 'rmmod', 'gradus_uc'], check=True)
    with (args.output / 'summary.csv').open('w') as out:
        writer = csv.writer(out)
        writer.writerow(['read_pct', 'mode', 'median_tps', 'reference_mode', 'change_vs_reference_pct'])
        for (ratio, mode), values in sorted(results.items()):
            reference_mode = 'wc-opt' if mode == 'tigon' else 'original'
            reference = results.get((ratio, reference_mode))
            delta = round(100 * (median(values) / median(reference) - 1), 2) if reference else ''
            writer.writerow([ratio, mode, round(median(values), 1), reference_mode if reference else '', delta])
            change = f' change {delta}%' if reference else ''
            print(f'Read {ratio}% {mode} median TPS {median(values):,.1f}{change}')
    print(f"Summary saved in {args.output / 'summary.csv'}")


if __name__ == '__main__':
    main()
