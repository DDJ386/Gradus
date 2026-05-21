import re

THROUGHPUT_RE = re.compile(r"average commit:\s*(?P<throughput>[^\s,]+)")
ABORT_RATE_RE = re.compile(r"abort_rate:\s*(?P<abort_rate>[^\s,]+)")
