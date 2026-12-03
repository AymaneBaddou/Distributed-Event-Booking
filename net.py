"""All node-to-node messaging goes through here (owner: Salma).

Also implements simulated network partitions/delays for the demo.

A simulated partition is two-sided:
  * outgoing: send() to a blocked peer returns None, as if the peer were unreachable;
  * incoming: every request carries an X-From-Node header, and node.py rejects
    requests from blocked peers with X-Partitioned, which send() also turns into None.
So cutting a node off only needs one /admin/partition call on that node.
"""
import time
from concurrent.futures import ThreadPoolExecutor

import requests

import config

_blocked = set()      # peer ids we pretend we cannot reach
_delay_ms = {}        # peer id -> artificial delay
_pool = ThreadPoolExecutor(max_workers=8)   # for parallel broadcast


def set_partition(peer_id: int, blocked: bool, delay_ms: int = 0):
    if blocked:
        _blocked.add(peer_id)
    else:
        _blocked.discard(peer_id)
    _delay_ms[peer_id] = delay_ms


def is_blocked(peer_id: int) -> bool:
    return peer_id in _blocked


def partition_state():
    """Current simulated network faults, shown in /status."""
    return {"blocked": sorted(_blocked),
            "delayMs": {p: d for p, d in _delay_ms.items() if d}}


def send(node_id, path, payload=None, timeout=1.0, method="POST"):
    """Send JSON to another node. Returns its JSON reply, or None if unreachable."""
    if node_id in _blocked:
        return None
    if _delay_ms.get(node_id):
        time.sleep(_delay_ms[node_id] / 1000)
    host, port = config.NODES[node_id]
    url = f"http://{host}:{port}{path}"
    headers = {"X-From-Node": str(config.MY_ID)}
    try:
        if method == "GET":
            r = requests.get(url, timeout=timeout, headers=headers)
        else:
            r = requests.post(url, json=payload or {}, timeout=timeout, headers=headers)
        if r.headers.get("X-Partitioned"):
            return None                     # the peer has cut us off
        body = r.json() if r.content else {}
        if not isinstance(body, dict):
            body = {"data": body}           # e.g. a JSON list reply
        body["_status"] = r.status_code
        return body
    except (requests.RequestException, ValueError):
        return None


def broadcast(path, payload=None, timeout=1.0):
    """Send to every peer in parallel. Returns {node_id: reply or None}.

    Parallel, so one dead peer costs at most `timeout` in total instead of
    once per peer (matters for heartbeats and 2PC).
    """
    futures = {n: _pool.submit(send, n, path, payload, timeout) for n in config.peers()}
    return {n: f.result() for n, f in futures.items()}