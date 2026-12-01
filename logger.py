"""Event logging for every node (owner: Salma).

Writes timestamped JSON lines to logs/node<ID>.log and prints them.
"t" is human-readable; "ts" is the Unix time in seconds, used by
scripts/merge_logs.py to sort the 3 node logs into one timeline.
"""
import json
import os
import threading
import time

import config

_lock = threading.Lock()


def log(event_type: str, **fields):
    now = time.time()   # read the clock once so "t" and "ts" always agree
    line = json.dumps({
        "t": time.strftime("%H:%M:%S", time.localtime(now)) + f".{int(now * 1000) % 1000:03d}",
        "ts": round(now, 3),
        "node": config.MY_ID,
        "event": event_type,
        **fields,
    })
    os.makedirs("logs", exist_ok=True)
    with _lock:
        print(line, flush=True)
        with open(f"logs/node{config.MY_ID}.log", "a") as f:
            f.write(line + "\n")