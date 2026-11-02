import re

THROUGHPUT_RE = re.compile(r"average commit:\s*(?P<throughput>[^\s,]+)")
ABORT_RATE_RE = re.compile(r"abort_rate:\s*(?P<abort_rate>[^\s,]+)")
LOCAL_WORK_RE = re.compile(r"avg local_work:\s*(?P<local_work>[^\s,]+)\s*us")
LOCAL_PROCESS_RE = re.compile(r"avg local_process:\s*(?P<local_process>[^\s,]+)\s*us")
MESSAGE_WAIT_RE = re.compile(r"avg message_wait:\s*(?P<message_wait>[^\s,]+)\s*us")
TXN_COMMIT_LATENCY_RE = re.compile(
    r"txn commit latency:\s*(?P<p50_latency>[^\s]+)\s*us\s*\(50%\).*?"
    r"(?P<p99_latency>[^\s]+)\s*us\s*\(99%\)"
)
DISTRIBUTED_TRANSACTION_RE = re.compile(
    r"distributed_transaction:\s*(?P<distributed_transaction>[^\s,]+)\s*"
    r"\((?P<distributed_transaction_rate>[^\s,%]+)%\)"
)
ACCESS_RE = re.compile(
    r"access:\s*(?P<access>\d+),\s*access_with_req:\s*(?P<access_with_req>\d+)\s*"
    r"\((?P<access_with_req_rate>[^\s,%]+)%\)"
)
FINAL_HOTSET_RE = re.compile(
    r"final hotset size:\s*(?P<final_hotset_size>\d+),\s*capacity:\s*(?P<final_hotset_capacity>\d+)"
)
PROMOTION_SUMMARY_RE = re.compile(
    r"Gradus promotion summary: promotion_count=(?P<promotion_count>\d+)\s+"
    r"promoted_bytes=(?P<promoted_bytes>\d+)\s+demotion_count=(?P<demotion_count>\d+)\s+"
    r"demoted_bytes=(?P<demoted_bytes>\d+)\s+local_value_accesses=(?P<local_value_accesses>\d+)\s+"
    r"cxl_value_accesses=(?P<cxl_value_accesses>\d+)"
)
