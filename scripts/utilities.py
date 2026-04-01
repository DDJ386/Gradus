import os
import glob
import subprocess as sp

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
    