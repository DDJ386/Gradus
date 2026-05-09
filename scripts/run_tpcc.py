import os
import time
import signal
import subprocess as sp
import typing
import resource
import shlex

from utilities import kill_exps, clear_cxl_memory


def run_tpcc(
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
    neworder_remote_ratio: int,
    payment_remote_ratio: int,
    debug: bool = False,
    extra_args: list[str] | None = None,
):
    if debug:
        resource.setrlimit(resource.RLIMIT_CORE, (resource.RLIM_INFINITY, resource.RLIM_INFINITY))
    else:
        resource.setrlimit(resource.RLIMIT_CORE, (0, 0))

    bench_tpcc_path = os.path.abspath("./build/bench_tpcc")
    cmd = [
        "numactl",
        "--membind=0",
        bench_tpcc_path,
        "--logtostderr=1",
        f"--host_num={host_num}",
        f"--partition_num={partition_num}",
        f"--threads={worker_num}",
        f"--log_path={log_path}",
        f"--wal_group_commit_time={wal_group_commit_time}",
        f"--wal_group_commit_size={wal_group_commit_size}",
        f"--time_to_run={time_to_run}",
        f"--time_to_warmup={time_to_warmup}",
        f"--time_to_cooldown={time_to_cooldown}",
        f"--use_cxl_transport={use_cxl_transport}",
        f"--cxl_trans_entry_struct_size={cxl_trans_entry_size}",
        f"--cxl_trans_entry_num={cxl_trans_entry_num}",
        f"--protocol={protocol}",
        f"--query={query_type}",
        f"--neworder_dist={neworder_remote_ratio}",
        f"--payment_dist={payment_remote_ratio}",
    ]
    cmd.extend(extra_args or [])
    print("Running tpcc...")

    processes: list[sp.Popen[bytes]] = []
    files: list[typing.TextIO] = []
    os.makedirs("results/logs/tpcc", exist_ok=True)

    for host in range(host_num):
        full_cmd = cmd + [f"--id={host}"]
        logfile = f"results/logs/tpcc/{protocol}_hn{host_num}_pn{partition_num}_w{worker_num}_h{host}_n{neworder_remote_ratio}_p{payment_remote_ratio}.log"
        f = open(logfile, "w")
        p = sp.Popen(full_cmd, stdout=f, stderr=f)
        print(
            f"Started process for host {host} with PID {p.pid}, logging to {logfile}"
            + (" (debug mode)" if debug else "")
        )
        processes.append(p)
        files.append(f)
    end_time = time.time() + time_to_run + 60 * 5
    for p in processes:
        try:
            remaining = max(0.0, end_time - time.time()) if not debug else None
            p.wait(timeout=remaining)
            if p.returncode is not None and p.returncode < 0:
                print(f"Process with PID {p.pid} exited by signal {-p.returncode}")
            else:
                print(f"Process with PID {p.pid} exited with code {p.returncode}")
        except sp.TimeoutExpired:
            print(f"Process with PID {p.pid} timed out. Killing it.")
            p.send_signal(signal.SIGQUIT)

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

    # for host_num in range(1, 16 + 1):
    #     for worker_num in range(1, 16 + 1):
    #         for protocol in ["Gradus", "TwoPLPasha"]:
    #             if (host_num * worker_num) > 32:
    #                 continue
    #             for neworder_remote_ratio, payment_remote_ratio in [(0, 0), (10, 15)]:
    #                 kill_exps()
    #                 clear_cxl_memory()
    #                 run_tpcc(
    #                     host_num=host_num,
    #                     worker_num=worker_num,
    #                     partition_num=16,
    #                     log_path="",
    #                     wal_group_commit_time=0,
    #                     wal_group_commit_size=0,
    #                     time_to_run=10,
    #                     time_to_warmup=3,
    #                     time_to_cooldown=3,
    #                     use_cxl_transport=True,
    #                     cxl_trans_entry_size=2048,
    #                     cxl_trans_entry_num=8192,
    #                     protocol=protocol,
    #                     query_type="mixed",
    #                     neworder_remote_ratio=neworder_remote_ratio,
    #                     payment_remote_ratio=payment_remote_ratio,
    #                     debug=debug,
    #                     extra_args=passthrough_args,
    #                 )

    kill_exps()
    clear_cxl_memory()
    run_tpcc(
        host_num=3,
        worker_num=2,
        partition_num=6,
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
        query_type="mixed",
        neworder_remote_ratio=10,
        payment_remote_ratio=15,
        debug=debug,
        extra_args=passthrough_args,
    )
