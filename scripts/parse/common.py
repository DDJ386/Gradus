import re

LOG_FILE_RE = re.compile(
    r"^(?P<protocol>.+)_hn(?P<host_num>\d+)_pn(?P<partition_num>\d+)_w(?P<worker_num>\d+)_h(?P<host_id>\d+)_(?P<query_type>.+)_n(?P<neworder_ratio>\d+)_p(?P<payment_ratio>\d+)\.log$"
)

THROUGHPUT_RE = re.compile(r"average commit:\s*(?P<throughput>[^\s,]+)")
ABORT_RATE_RE = re.compile(r"abort_rate:\s*(?P<abort_rate>[^\s,]+)")