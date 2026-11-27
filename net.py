"""All node-to-node messaging goes through here (owner: Salma).

Also implements simulated network partitions/delays for the demo.
"""
import time
import requests

import config

_blocked = set()      # peer ids we pretend we cannot reach
_delay_ms = {}        # peer id -> artificial delay


def set_partition(peer_id: int, blocked: bool, delay_ms: int = 0):
    if blocked:
        _blocked.add(peer_id)
    else:
        _blocked.discard(peer_id)
    _delay_ms[peer_id] = delay_ms


def is_blocked(peer_id: int) -> bool:
    return peer_id in _blocked


def send(node_id, path, payload=None, timeout=1.0, method="POST"):
    """Send JSON to another node. Returns its JSON reply, or None if unreachable."""
    if node_id in _blocked:
        return None
    if _delay_ms.get(node_id):
        time.sleep(_delay_ms[node_id] / 1000)
    host, port = config.NODES[node_id]
    url = f"http://{host}:{port}{path}"
    try:
        if method == "GET":
            r = requests.get(url, timeout=timeout)
        else:
            r = requests.post(url, json=payload or {}, timeout=timeout)
        body = r.json() if r.content else {}
        body["_status"] = r.status_code
        return body
    except (requests.RequestException, ValueError):
        return None


def broadcast(path, payload=None, timeout=1.0):
    """Send to every peer. Returns {node_id: reply or None}."""
    return {n: send(n, path, payload, timeout) for n in config.peers()}
