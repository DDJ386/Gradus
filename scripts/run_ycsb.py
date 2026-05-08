import os
import time
import subprocess as sp
import typing
from utilities import kill_exps, clear_cxl_memory
import resource


def run_ycsb(
    host_num: int,
    worker_num: int,
    partition_num: int,
    log_path: str,
    wal_group_commit_time: int,
    wal_group_commit_size: int,
    time_to_run: int,
    time_to_warmup: int,
    time_to_cooldown: int,
    use_cxl_transport: bool,
    cxl_trans_entry_size: int,
    cxl_trans_entry_num: int,
    protocol: str,
    query_type: str,
    read_only_ratio: int,
    cross_ratio: int,
    zipf_theta: float,
    num_key: int,
    debug: bool = False,
    extra_args: list[str] | None = None,
):
    if debug:
        resource.setrlimit(resource.RLIMIT_CORE, (resource.RLIM_INFINITY, resource.RLIM_INFINITY))
    else:
        resource.setrlimit(resource.RLIMIT_CORE, (0, 0))

    cmd = [
        "numactl",
        "--membind=0",
        "./build/bench_ycsb",
        "--logtostderr=1",
        f"--host_num={host_num}",
        f"--partition_num={partition_num}",
        f"--threads={worker_num}",
        f"--log_path={log_path}",
        f"--wal_group_commit_time={wal_group_commit_time}",
        f"--wal_group_commit_size={wal_group_commit_size}",
        f"--time_to_cooldown={time_to_cooldown}",
        f"--time_to_run={time_to_run}",
        f"--time_to_warmup={time_to_warmup}",
        f"--use_cxl_transport={use_cxl_transport}",
        f"--cxl_trans_entry_struct_size={cxl_trans_entry_size}",
        f"--cxl_trans_entry_num={cxl_trans_entry_num}",
        f"--protocol={protocol}",
        f"--query={query_type}",
        f"--read_only_ratio={read_only_ratio}",
        f"--cross_ratio={cross_ratio}",
        f"--zipf={zipf_theta}",
        f"--keys={num_key}",
    ]
    cmd.extend(extra_args or [])
    print("Running ycsb...")

    processes: list[sp.Popen[bytes]] = []
    files: list[typing.TextIO] = []
    os.makedirs("results/logs/ycsb", exist_ok=True)

    for host in range(host_num):
        full_cmd = cmd + [f"--id={host}"]
        logfile = f"results/logs/ycsb/{protocol}_hn{host_num}_w{worker_num}_h{host}_{query_type}.log"
        f = open(logfile, "w")
        p = sp.Popen(full_cmd, stdout=f, stderr=f)
        print(
            f"Started process for host {host} with PID {p.pid}, logging to {logfile}"
            + (" (debug mode)" if debug else "")
        )
        processes.append(p)
        files.append(f)
    end_time = time.time() + time_to_run + 60
    for p in processes:
        try:
            remaining = max(0.0, end_time - time.time())
            p.wait(timeout=remaining)
        except sp.TimeoutExpired:
            print(f"Process with PID {p.pid} timed out. Killing it.")
            p.kill()

    for f in files:
        f.close()


if __name__ == "__main__":
    import sys
    import argparse

    passthrough_args = []
    if "--" in sys.argv:
        idx = sys.argv.index("--")
        passthrough_args = sys.argv[idx + 1 :]
        sys.argv = sys.argv[:idx]
    parser = argparse.ArgumentParser()
    parser.add_argument("--debug", action="store_true")
    args = parser.parse_args()
    debug: bool = args.debug

    kill_exps()
    clear_cxl_memory()
    run_ycsb(
        host_num=3,
        worker_num=2,
        partition_num=3,
        log_path="",
        wal_group_commit_time=0,
        wal_group_commit_size=0,
        time_to_run=10,
        time_to_warmup=3,
        time_to_cooldown=2,
        use_cxl_transport=True,
        cxl_trans_entry_size=2048,
        cxl_trans_entry_num=8192,
        protocol="TwoPLPasha",
        query_type="rmw",
        read_only_ratio=10,
        cross_ratio=30,
        zipf_theta=0.7,
        num_key=30000,
        debug=debug,
        extra_args=passthrough_args,
    )
