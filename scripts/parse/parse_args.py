import argparse

from dataclasses import dataclass

@dataclass(frozen=True)
class Args:
    log_dir: str
    output_dir: str

def parse_args() -> Args:
    parser = argparse.ArgumentParser(description="Plot TPCC worker/host/ratio sweeps from log files.")
    parser.add_argument("--log-dir", default="results/logs/tpcc", help="directory containing TPCC logs")
    parser.add_argument("--output-dir", default="results/figures/tpcc", help="directory to write figures")
    args = parser.parse_args()

    return Args(**vars(args))