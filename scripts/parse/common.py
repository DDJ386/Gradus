import re

THROUGHPUT_RE = re.compile(r"average commit:\s*(?P<throughput>[^\s,]+)")
ABORT_RATE_RE = re.compile(r"abort_rate:\s*(?P<abort_rate>[^\s,]+)")
LOCAL_WORK_RE = re.compile(r"avg local_work:\s*(?P<local_work>[^\s,]+)\s*us")
LOCAL_PROCESS_RE = re.compile(r"avg local_process:\s*(?P<local_process>[^\s,]+)\s*us")
MESSAGE_WAIT_RE = re.compile(r"avg message_wait:\s*(?P<message_wait>[^\s,]+)\s*us")
DISTRIBUTED_TRANSACTION_RE = re.compile(
    r"distributed_transaction:\s*(?P<distributed_transaction>[^\s,]+)\s*"
    r"\((?P<distributed_transaction_rate>[^\s,%]+)%\)"
)
FINAL_HOTSET_RE = re.compile(
    r"final hotset size:\s*(?P<final_hotset_size>\d+),\s*capacity:\s*(?P<final_hotset_capacity>\d+)"
)
