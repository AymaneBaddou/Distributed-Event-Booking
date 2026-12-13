"""DEBS dashboard: a small web UI that shows the cluster live and runs the demo scenarios.

It is NOT one of the 3 cluster nodes: it is a client that only talks to the
nodes' public HTTP endpoints (/status, /map, /events, /book, /admin/...).
The browser talks only to this server, which forwards to the nodes, so no
node code had to change (and the browser never has to reach the VMs itself).

Run (from the project root):
    LOCAL=1 python3 ui/server.py          # nodes on this machine (ports 5001-5003)
    python3 ui/server.py                  # on svm-11, nodes on the 3 VMs
Then open http://localhost:8093   (UI_PORT changes the port)
"""
import os
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

import requests
from flask import Flask, jsonify, request, send_from_directory

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import config  # noqa: E402  (same node addresses as the cluster)

app = Flask(__name__, static_folder=None)
HERE = os.path.dirname(os.path.abspath(__file__))
_log = []                     # recent actions shown in the UI's activity panel
_log_lock = threading.Lock()
_load = {"running": False, "sent": 0, "codes": {}}


def url(node_id, path):
    host, port = config.NODES[node_id]
    return f"http://{host}:{port}{path}"


def note(kind, text):
    with _log_lock:
        _log.append({"t": time.strftime("%H:%M:%S"), "kind": kind, "text": text})
        del _log[:-60]


def get(node_id, path, timeout=0.8):
    try:
        return requests.get(url(node_id, path), timeout=timeout).json()
    except Exception:
        return None


def post(node_id, path, payload, timeout=3):
    """POST to a node; returns (status, body), or (None, None) if unreachable."""
    try:
        r = requests.post(url(node_id, path), json=payload, timeout=timeout)
        return r.status_code, (r.json() if r.content else {})
    except Exception:
        return None, None


def post_following_redirect(node_id, path, payload):
    """Like a real client: if the node answers 307, retry once at the owner."""
    hops = [node_id]
    status, body = post(node_id, path, payload)
    if status == 307 and body and body.get("owner"):
        hops.append(body["owner"])
        status, body = post(body["owner"], path, payload)
    return status, body, hops


# ---------------------------------------------------------------------------
# Pages
# ---------------------------------------------------------------------------
@app.get("/")
def index():
    return send_from_directory(HERE, "index.html")


# ---------------------------------------------------------------------------
# Read: cluster state for the dashboard (polled every second)
# ---------------------------------------------------------------------------
@app.get("/api/cluster")
def cluster():
    with ThreadPoolExecutor(max_workers=6) as ex:
        statuses = dict(zip(config.NODES, ex.map(lambda n: get(n, "/status"), config.NODES)))
        maps = dict(zip(config.NODES, ex.map(lambda n: get(n, "/map"), config.NODES)))

    # The map shown is the one with the highest version among nodes that have quorum
    best = None
    for n in config.NODES:
        st, mp = statuses.get(n), maps.get(n)
        if st and mp and st.get("coordinator") is not None:
            if best is None or mp.get("version", 0) > best.get("version", 0):
                best = mp
    if best is None:
        best = next((m for m in maps.values() if m), {"version": 0, "events": {}})

    # Seat states: ask one live node for the cluster view (each seat read from its owner)
    events = {}
    for n in config.NODES:
        if statuses.get(n):
            data = get(n, "/events?scope=cluster", timeout=1.5)
            if data and "events" in data:
                events = data["events"]
                break

    with _log_lock:
        log = list(reversed(_log[-25:]))
    return jsonify(nodes={str(n): statuses[n] for n in config.NODES},
                   map=best, events=events, log=log, load=_load)


# ---------------------------------------------------------------------------
# Actions (one per demo feature)
# ---------------------------------------------------------------------------
@app.post("/api/create")
def create():
    d = request.get_json(force=True)
    node, event, seats = int(d.get("node", 1)), d.get("eventId", "E1"), int(d.get("totalSeats", 100))
    name = (d.get("name") or event).strip()
    status, body = post(node, "/events/create", {"requestId": str(uuid.uuid4()), "eventId": event,
                                                   "name": name, "totalSeats": seats}, timeout=8)
    note("ok" if status == 200 else "err", f"Create {event} ({seats} seats) on node {node} → {status} {body}")
    return jsonify(status=status, body=body)


@app.post("/api/book")
def book():
    d = request.get_json(force=True)
    node = int(d.get("node", 1))
    payload = {"requestId": str(uuid.uuid4()), "eventId": d.get("eventId", "E1"),
               "seatId": int(d.get("seatId", 1)), "userId": d.get("userId") or "guest"}
    status, body, hops = post_following_redirect(node, "/book", payload)
    route = " → ".join(f"node {h}" for h in hops)
    kind = "ok" if status == 200 else "err"
    note(kind, f"{payload['userId']} books seat {payload['seatId']} via {route} → {status} {body}")
    return jsonify(status=status, body=body, hops=hops)


@app.post("/api/cancel")
def cancel():
    d = request.get_json(force=True)
    node = int(d.get("node", 1))
    payload = {"requestId": str(uuid.uuid4()), "bookingId": d.get("bookingId", "")}
    status, body, hops = post_following_redirect(node, "/cancel", payload)
    route = " → ".join(f"node {h}" for h in hops)
    note("ok" if status == 200 else "err", f"Cancel {payload['bookingId']} via {route} → {status} {body}")
    return jsonify(status=status, body=body, hops=hops)


@app.post("/api/race")
def race():
    """Many clients try to book the same seat at the same moment."""
    d = request.get_json(force=True)
    event, seat, n = d.get("eventId", "E1"), int(d.get("seatId", 1)), int(d.get("clients", 10))

    def one(i):
        return post_following_redirect(1 + i % 3, "/book", {"requestId": str(uuid.uuid4()), "eventId": event,
                                                            "seatId": seat, "userId": f"racer{i}"})[0]
    with ThreadPoolExecutor(max_workers=n) as ex:
        codes = list(ex.map(one, range(n)))
    won = codes.count(200)
    note("ok" if won == 1 else "err",
         f"Race: {n} clients for seat {seat} → {won} booked, {codes.count(409)} refused (409)")
    return jsonify(codes=codes)


@app.post("/api/load")
def load():
    """Sustained booking load on one event (to trigger a split), routed to each seat's owner."""
    d = request.get_json(force=True)
    event, seconds, rps = d.get("eventId", "E1"), int(d.get("seconds", 20)), int(d.get("rps", 40))
    if _load["running"]:
        return jsonify(started=False)

    def run():
        _load.update(running=True, sent=0, codes={})
        note("info", f"Load started: ~{rps} bookings/s on {event} for {seconds} s")
        end, i = time.time() + seconds, 0
        with ThreadPoolExecutor(max_workers=10) as ex:
            while time.time() < end:
                mp = get(1, "/map") or get(2, "/map") or get(3, "/map") or {}
                for _ in range(rps // 4):          # refresh the map 4 times a second
                    seat = i % 100 + 1
                    owner = next((b["owner"] for b in mp.get("events", {}).get(event, [])
                                  if b["seats"][0] <= seat <= b["seats"][1]), 1)

                    def send(s=seat, o=owner, k=i):
                        code = post(o, "/book", {"requestId": str(uuid.uuid4()), "eventId": event,
                                                 "seatId": s, "userId": f"load{k}"})[0]
                        _load["codes"][str(code)] = _load["codes"].get(str(code), 0) + 1
                    ex.submit(send)
                    i += 1
                    _load["sent"] = i
                time.sleep(0.25)
        _load["running"] = False
        note("info", f"Load stopped after {i} requests {_load['codes']}")

    threading.Thread(target=run, daemon=True).start()
    return jsonify(started=True)


@app.post("/api/crash")
def crash():
    node = int(request.get_json(force=True)["node"])
    status, _ = post(node, "/admin/crash", {}, timeout=2)
    note("err", f"Node {node} crashed" if status else f"Node {node} was already down")
    return jsonify(status=status)


@app.post("/api/partition")
def partition():
    """Cut a node off from the others (both directions), or heal it."""
    d = request.get_json(force=True)
    node, blocked = int(d["node"]), bool(d["blocked"])
    for other in config.NODES:
        if other != node:
            post(node, "/admin/partition", {"peerId": other, "blocked": blocked}, timeout=2)
            post(other, "/admin/partition", {"peerId": node, "blocked": blocked}, timeout=2)
    note("err" if blocked else "ok", f"Node {node} {'cut off from the network' if blocked else 'reconnected'}")
    return jsonify(ok=True)


if __name__ == "__main__":
    port = int(os.environ.get("UI_PORT", "8093"))
    print(f"DEBS dashboard on http://localhost:{port}  (nodes: {config.NODES})")
    app.run(host="127.0.0.1", port=port, threaded=True)
