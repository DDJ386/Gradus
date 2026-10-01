import os
import glob
import subprocess as sp
import time
import signal
import shutil
import typing
from pathlib import Path
from string import Template


def _cpulist_contains(cpulist: str, cpu: int) -> bool:
    for item in cpulist.strip().split(","):
        if not item:
            continue
        bounds = item.split("-", 1)
        start = int(bounds[0])
        end = int(bounds[-1])
        if start <= cpu <= end:
            return True
    return False


def numa_node_for_host(host: int, worker_num: int) -> int:
    """Map all worker/rebuild cores reserved by a host to one NUMA node."""
    first_core = host * (worker_num + 1)
    last_core = first_core + worker_num
    node_root = Path("/sys/devices/system/node")
    matched_nodes = []
    for node_path in sorted(node_root.glob("node[0-9]*"), key=lambda p: int(p.name[4:])):
        cpulist = (node_path / "cpulist").read_text().strip()
        if any(_cpulist_contains(cpulist, core) for core in range(first_core, last_core + 1)):
            matched_nodes.append(int(node_path.name[4:]))
    if not matched_nodes:
        raise ValueError(f"host {host} cores {first_core}-{last_core} are not assigned to a NUMA node")
    if len(matched_nodes) != 1:
        raise ValueError(f"host {host} cores {first_core}-{last_core} cross NUMA nodes {matched_nodes}")
    return matched_nodes[0]


def kill_exps():
    print("killing all experiments...")
    sp.run(["pkill", "-9", "bench_tpcc"])
    sp.run(["pkill", "-9", "bench_ycsb"])
    sp.run(["pkill", "-9", "bench_smallbank"])
    sp.run(["pkill", "-9", "bench_tatp"])


def clear_cxl_memory():
    print("clearing CXL memory...")
    search_paths = ["/dev/shm/cxl_pod-*"]
    for pattern in search_paths:
        for file_path in glob.glob(pattern):
            try:
                os.remove(file_path)
            except OSError:
                pass


def launch_processes(
    cmd_base: list,
    host_num: int,
    logfile_dir: str,
    logfile_name: Template,
    time_to_run: int,
    extra_timeout: int = 60,
    debug: bool = False,
    worker_num: int | None = None,
):
    os.makedirs(logfile_dir, exist_ok=True)

    processes: list[sp.Popen] = []
    files: list[typing.TextIO] = []
    membind_by_host = None
    if worker_num is not None and shutil.which("numactl") is not None:
        membind_by_host = [numa_node_for_host(host, worker_num) for host in range(host_num)]

    for host in range(host_num):
        full_cmd = list(cmd_base)
        if membind_by_host is not None:
            full_cmd = ["numactl", f"--membind={membind_by_host[host]}", *full_cmd]
        full_cmd += [f"--id={host}"]
        logfile = logfile_dir + logfile_name.substitute(host_id=host)
        f = open(logfile, "w")
        child_env = os.environ.copy()
        stats_dir = child_env.get("TWO_PL_PASHA_ACCESS_STATS_DIR")
        if stats_dir:
            os.makedirs(stats_dir, exist_ok=True)
            child_env["TWO_PL_PASHA_ACCESS_STATS"] = os.path.join(stats_dir, f"host-{host}.csv")
        p = sp.Popen(full_cmd, stdout=f, stderr=f, env=child_env)
        print(
            f"Started process for host {host} with PID {p.pid}, logging to {logfile}"
            + (" (debug mode)" if debug else "")
        )
        processes.append(p)
        files.append(f)

    end_time = time.time() + time_to_run + extra_timeout
    for p in processes:
        try:
            remaining = max(0.0, end_time - time.time()) if not debug else None
            p.wait(timeout=remaining)
            if p.returncode is not None and p.returncode < 0:
                print(f"Process with PID {p.pid} exited by signal {-p.returncode}")
            elif p.returncode is not None and p.returncode > 0:
                print(f"Process with PID {p.pid} exited with code {p.returncode}")
        except sp.TimeoutExpired:
            print(f"Process with PID {p.pid} timed out. Killing it.")
            p.send_signal(signal.SIGQUIT)

    for f in files:
        f.close()
