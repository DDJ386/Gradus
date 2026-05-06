from run_tpcc import run_tpcc
from utilities import kill_exps, clear_cxl_memory

from time import sleep

wal_group_commit_time = 0
wal_group_commit_size = 0
time_to_run = 10
time_to_warmup = 3
time_to_cooldown = 0
use_cxl_transport = True
cxl_trans_entry_size = 2048
cxl_trans_entry_num = 8192
query_type="mixed"
neworder_remote_ratio=10
payment_remote_ratio=15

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
        debug=False,
    )

# for neworder_remote_ratio, payment_remote_ratio in [(0, 0), (10, 15), (20, 30), (30, 45), (40, 60), (60, 75), (80, 90)]:
for neworder_remote_ratio, payment_remote_ratio in [(0, 0)]:

    run(host_num=2, worker_num=16, partition_num=16, protocol="Gradus", neworder_remote_ratio=neworder_remote_ratio, payment_remote_ratio=payment_remote_ratio)
    run(host_num=2, worker_num=16, partition_num=16, protocol="TwoPLPasha", neworder_remote_ratio=neworder_remote_ratio, payment_remote_ratio=payment_remote_ratio)

    run(host_num=4, worker_num=8, partition_num=16, protocol="Gradus", neworder_remote_ratio=neworder_remote_ratio, payment_remote_ratio=payment_remote_ratio)
    run(host_num=4, worker_num=8, partition_num=16, protocol="TwoPLPasha", neworder_remote_ratio=neworder_remote_ratio, payment_remote_ratio=payment_remote_ratio)

    run(host_num=8, worker_num=4, partition_num=16, protocol="Gradus", neworder_remote_ratio=neworder_remote_ratio, payment_remote_ratio=payment_remote_ratio)
    run(host_num=8, worker_num=4, partition_num=16, protocol="TwoPLPasha", neworder_remote_ratio=neworder_remote_ratio, payment_remote_ratio=payment_remote_ratio)

    run(host_num=16, worker_num=2, partition_num=16, protocol="Gradus", neworder_remote_ratio=neworder_remote_ratio, payment_remote_ratio=payment_remote_ratio)
    run(host_num=16, worker_num=2, partition_num=16, protocol="TwoPLPasha", neworder_remote_ratio=neworder_remote_ratio, payment_remote_ratio=payment_remote_ratio)