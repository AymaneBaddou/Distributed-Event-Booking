"""Cluster configuration (owner: Salma).

Run locally with LOCAL=1 → all nodes on 127.0.0.1, ports 5001-5003.
On the course VMs, each node runs on its own machine.
"""
import os

LOCAL = os.environ.get("LOCAL") == "1"

if LOCAL:
    NODES = {1: ("127.0.0.1", 5001), 2: ("127.0.0.1", 5002), 3: ("127.0.0.1", 5003)}
else:
    NODES = {
        1: ("svm-11.cs.helsinki.fi", 5001),
        2: ("svm-11-2.cs.helsinki.fi", 5002),
        3: ("svm-11-3.cs.helsinki.fi", 5003),
    }

MY_ID = None

# Tunables shared by everyone
HEARTBEAT_INTERVAL = 1.0      # seconds
FAILURE_TIMEOUT = 3.0         # seconds without heartbeat -> node considered dead
SPLIT_THRESHOLD = 20          # requests/sec on one event -> split
MERGE_THRESHOLD = 5           # requests/sec -> merge back


def set_my_id(node_id: int):
    global MY_ID
    MY_ID = node_id


def peers():
    """All node ids except mine."""
    return [n for n in NODES if n != MY_ID]
