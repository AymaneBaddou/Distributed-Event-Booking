"""Event logging for every node (owner: Salma).

Writes timestamped lines to logs/node<ID>.log and prints them.
"""
import json
import os
import threading
import time

import config

_lock = threading.Lock()


def log(event_type: str, **fields):
    line = json.dumps({
        "t": time.strftime("%H:%M:%S") + f".{int(time.time() * 1000) % 1000:03d}",
        "node": config.MY_ID,
        "event": event_type,
        **fields,
    })
    os.makedirs("logs", exist_ok=True)
    with _lock:
        print(line, flush=True)
        with open(f"logs/node{config.MY_ID}.log", "a") as f:
            f.write(line + "\n")
