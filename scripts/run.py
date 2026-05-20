from run_tpcc import run_tpcc
from utilities import kill_exps, clear_cxl_memory

from time import sleep

wal_group_commit_time = 0
wal_group_commit_size = 0
time_to_run = 15
time_to_warmup = 5
time_to_cooldown = 1
use_cxl_transport = True
cxl_trans_entry_size = 2048
cxl_trans_entry_num = 8192
query_type="mixed"
neworder_remote_ratio=10
payment_remote_ratio=15
gradus_hotset_sample_probability=0.1
gradus_hotset_window_ms=1000
gradus_hotset_heap_capacity=1024
gradus_hotset_sketch_width=2048
gradus_hotset_sketch_depth=4

def run(host_num: int, worker_num: int, partition_num: int, protocol: str,neworder_remote_ratio: int, payment_remote_ratio: int):
    kill_exps()
    clear_cxl_memory()

    sleep(3)

    run_tpcc(
        host_num=host_num,
        worker_num=worker_num,
        partition_num=partition_num,
        log_path="",
        wal_group_commit_time=wal_group_commit_time,
        wal_group_commit_size=wal_group_commit_size,
        time_to_run=time_to_run,
        time_to_warmup=time_to_warmup,
        time_to_cooldown=time_to_cooldown,
        use_cxl_transport=use_cxl_transport,
        cxl_trans_entry_size=cxl_trans_entry_size,
        cxl_trans_entry_num=cxl_trans_entry_num,
        protocol=protocol,
        query_type=query_type,
        neworder_remote_ratio=neworder_remote_ratio,
        payment_remote_ratio=payment_remote_ratio,
        gradus_hotset_sample_probability=gradus_hotset_sample_probability,
        gradus_hotset_window_ms=gradus_hotset_window_ms,
        gradus_hotset_heap_capacity=gradus_hotset_heap_capacity,
        gradus_hotset_sketch_width=gradus_hotset_sketch_width,
        gradus_hotset_sketch_depth=gradus_hotset_sketch_depth,
        debug=False,
    )

for neworder_remote_ratio, payment_remote_ratio in [(0,0), (10, 15), (20, 30), (30, 45), (40, 60), (50, 75), (60, 90)]:

    run(host_num=1, worker_num=16, partition_num=8, protocol="Gradus", neworder_remote_ratio=neworder_remote_ratio, payment_remote_ratio=payment_remote_ratio)
    
    run(host_num=2, worker_num=8, partition_num=8, protocol="Gradus", neworder_remote_ratio=neworder_remote_ratio, payment_remote_ratio=payment_remote_ratio)

    run(host_num=4, worker_num=4, partition_num=8, protocol="Gradus", neworder_remote_ratio=neworder_remote_ratio, payment_remote_ratio=payment_remote_ratio)

    run(host_num=8, worker_num=2, partition_num=8, protocol="Gradus", neworder_remote_ratio=neworder_remote_ratio, payment_remote_ratio=payment_remote_ratio)

    # run(host_num=16, worker_num=1, partition_num=16, protocol="Gradus", neworder_remote_ratio=neworder_remote_ratio, payment_remote_ratio=payment_remote_ratio)

    # run(host_num=16, worker_num=1, partition_num=16, protocol="Gradus", neworder_remote_ratio=neworder_remote_ratio, payment_remote_ratio=payment_remote_ratio)

