import os
import subprocess as sp
from utilities import kill_exps, clear_cxl_memory

def run_tpcc(
    host_num: int,
    worker_num: int,
    log_path: str,
    wal_group_commit_time: int,
    wal_group_commit_size: int,
    time_to_run: int,
    time_to_warmup: int,
    use_cxl_transport: bool,
    cxl_trans_entry_size: int,
    cxl_trans_entry_num: int,
    protocol: str,
    query_type: str,
    neworder_remote_ratio: int,
    payment_remote_ratio: int,
):
    cmd = [
        "numactl",
        "--membind=0",
        "./build/bench_tpcc",
        "--logtostderr=1",
        f"--host_num={host_num}",
        f"--partition_num={host_num * worker_num}",
        f"--threads={worker_num}",
        f"--log_path={log_path}",
        f"--wal_group_commit_time={wal_group_commit_time}",
        f"--wal_group_commit_size={wal_group_commit_size}",
        f"--time_to_run={time_to_run}",
        f"--time_to_warmup={time_to_warmup}",
        f"--use_cxl_transport={use_cxl_transport}",
        f"--cxl_trans_entry_struct_size={cxl_trans_entry_size}",
        f"--cxl_trans_entry_num={cxl_trans_entry_num}",
        f"--protocol={protocol}",
        f"--query={query_type}", 
        f"--neworder_dist={neworder_remote_ratio}",
        f"--payment_dist={payment_remote_ratio}",
    ]
    print("Running tpcc...")

    processes = []
    files = []
    os.makedirs("results/logs/tpcc", exist_ok=True)

    for host in range(host_num):
        full_cmd = cmd + [f"--id={host}"]
        logfile = f"results/logs/tpcc/{protocol}_hn{host_num}_w{worker_num}_h{host}_n{neworder_remote_ratio}_p{payment_remote_ratio}.log"
        f = open(logfile, "w")
        p = sp.Popen(full_cmd, stdout=f, stderr=f)
        processes.append(p)
        files.append(f)
    for p in processes:
        p.wait(timeout=time_to_run + 60)

    for f in files:
        f.close()


if __name__ == "__main__":
    kill_exps()
    clear_cxl_memory()
    debug: bool = False
    run_tpcc(
        host_num=3,
        worker_num=5,
        log_path="",
        wal_group_commit_time=0,
        wal_group_commit_size=0,
        time_to_run=25,
        time_to_warmup=15,
        use_cxl_transport=True,
        cxl_trans_entry_size=2048,
        cxl_trans_entry_num=8192,
        protocol="Gradus",
        query_type="mixed",
        neworder_remote_ratio=10,
        payment_remote_ratio=15,
    )
    