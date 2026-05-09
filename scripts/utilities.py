import os
import glob
import resource
import subprocess as sp
import time
import signal
import typing
from string import Template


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
):
    if debug:
        resource.setrlimit(resource.RLIMIT_CORE, (resource.RLIM_INFINITY, resource.RLIM_INFINITY))
    else:
        resource.setrlimit(resource.RLIMIT_CORE, (0, 0))

    os.makedirs(logfile_dir, exist_ok=True)

    processes: list[sp.Popen] = []
    files: list[typing.TextIO] = []

    for host in range(host_num):
        full_cmd = cmd_base + [f"--id={host}"]
        logfile = logfile_dir + logfile_name.substitute(host_id=host)
        f = open(logfile, "w")
        p = sp.Popen(full_cmd, stdout=f, stderr=f)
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
            else:
                print(f"Process with PID {p.pid} exited with code {p.returncode}")
        except sp.TimeoutExpired:
            print(f"Process with PID {p.pid} timed out. Killing it.")
            p.send_signal(signal.SIGQUIT)

    for f in files:
        f.close()
