"""Load test for DEBS (owner: Salma).

Three modes, one per demo/benchmark need:

  race     Demo scenario 1. Many clients try to book THE SAME seat at once.
           Expected: exactly one 200, all others 409 SEAT_TAKEN.

  burst    Demo scenario 2. Sends a steady stream of bookings (default 30 req/s)
           to one event to push it over the split threshold (20 req/s), then
           stops and keeps watching so you can see the merge (< 5 req/s).
           Prints every node's /status once a second during the run.

  latency  Benchmark. One client books seats one after another and reports
           latency and throughput (baseline numbers for the report).

Run it ON A VM (your Mac cannot reach the nodes directly), e.g.:
    ssh svm-11 "cd debs && python3 client/loadtest.py race"
    ssh svm-11 "cd debs && python3 client/loadtest.py burst --rate 30 --seconds 20"
    ssh svm-11 "cd debs && python3 client/loadtest.py latency --count 200"
Locally:
    LOCAL=1 python3 client/loadtest.py race

Add --out results.json to any mode to save the numbers for the report.
"""
import argparse
import json
import os
import statistics
import sys
import threading
import time
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

import requests

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import config  # noqa: E402

_local = threading.local()


def session():
    """One HTTP session per thread, so connections are reused (lower latency)."""
    if not hasattr(_local, "s"):
        _local.s = requests.Session()
    return _local.s


def url(node_id, path):
    host, port = config.NODES[node_id]
    return f"http://{host}:{port}{path}"


def post(path, payload, node_id, max_hops=3, frozen_retries=5):
    """POST like the CLI does: follow 307 to the owner, retry briefly on 503 (block frozen).

    Returns (status_code, body, latency_seconds, redirects, frozen_retries_used).
    Status 0 means the node could not be reached.
    """
    start = time.perf_counter()
    redirects = retries = 0
    node = node_id
    while True:
        try:
            r = session().post(url(node, path), json=payload, timeout=3)
        except requests.RequestException:
            return 0, {"error": "UNREACHABLE"}, time.perf_counter() - start, redirects, retries
        try:
            body = r.json()
        except ValueError:
            body = {}
        if r.status_code == 307 and redirects < max_hops:
            redirects += 1
            node = int(body["owner"])
            continue
        if r.status_code == 503 and retries < frozen_retries:   # block moving during a split
            retries += 1
            time.sleep(0.05)
            continue
        return r.status_code, body, time.perf_counter() - start, redirects, retries


def create_event(event_id, seats):
    code, body, _, _, _ = post("/events/create", {"requestId": str(uuid.uuid4()),
                                                  "eventId": event_id, "name": event_id,
                                                  "totalSeats": seats}, node_id=1)
    print(f"create {event_id} ({seats} seats): {code} {body}")
    return code == 200


def get_status(node_id):
    try:
        return session().get(url(node_id, "/status"), timeout=1).json()
    except (requests.RequestException, ValueError):
        return None


def print_cluster(prefix=""):
    """One line per node: alive? coordinator, map version, load."""
    for n in config.NODES:
        s = get_status(n)
        if s is None:
            print(f"{prefix}node {n}: DOWN")
        else:
            print(f"{prefix}node {n}: coord={s.get('coordinator')} map=v{s.get('mapVersion')} "
                  f"alive={s.get('alive')} load={s.get('load')}")


def summarize(results, elapsed):
    """results: list of (status, latency, redirects, retries)."""
    codes = Counter(r[0] for r in results)
    lat_ms = sorted(r[1] * 1000 for r in results if r[0] != 0)
    out = {
        "requests": len(results),
        "elapsedSeconds": round(elapsed, 2),
        "throughputPerSecond": round(len(results) / elapsed, 1) if elapsed else None,
        "statusCounts": {str(k): v for k, v in sorted(codes.items())},
        "redirected": sum(1 for r in results if r[2] > 0),
        "frozenRetries": sum(r[3] for r in results),
    }
    if lat_ms:
        out["latencyMs"] = {
            "avg": round(statistics.mean(lat_ms), 1),
            "p50": round(lat_ms[len(lat_ms) // 2], 1),
            "p95": round(lat_ms[int(len(lat_ms) * 0.95) - 1 if len(lat_ms) > 1 else 0], 1),
            "max": round(lat_ms[-1], 1),
        }
    print(json.dumps(out, indent=2))
    return out


# ---------------------------------------------------------------- modes

def run_race(args):
    """Scenario 1: many clients race for the same seat."""
    event = args.event or f"RACE-{uuid.uuid4().hex[:4]}"
    if not create_event(event, 10):
        return None
    nodes = list(config.NODES)
    barrier = threading.Barrier(args.clients)

    def one(i):
        barrier.wait()            # release all clients at the same moment
        code, body, lat, red, ret = post("/book", {
            "requestId": str(uuid.uuid4()), "eventId": event,
            "seatId": args.seat, "userId": f"user{i}"}, node_id=nodes[i % len(nodes)])
        return code, lat, red, ret, body

    print(f"{args.clients} clients booking seat {args.seat} of {event} at the same time...")
    start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=args.clients) as ex:
        results = list(ex.map(one, range(args.clients)))
    elapsed = time.perf_counter() - start

    winners = [r[4] for r in results if r[0] == 200]
    out = summarize([r[:4] for r in results], elapsed)
    ok = len(winners) == 1 and all(r[0] in (200, 409) for r in results)
    print(f"Winners: {len(winners)} {winners}")
    print("RESULT:", "PASS - exactly one booking, no double booking" if ok else "FAIL - check the logs")
    out.update(mode="race", event=event, winners=len(winners), passed=ok)
    return out


def run_burst(args):
    """Scenario 2: steady high load on one event, then silence to allow a merge."""
    event = args.event or f"HOT-{uuid.uuid4().hex[:4]}"
    total = int(args.rate * args.seconds)
    if not create_event(event, args.seats):
        return None
    nodes = list(config.NODES)
    results = []
    lock = threading.Lock()
    stop = threading.Event()

    def watch():
        t0 = time.time()
        while not stop.is_set():
            print(f"--- t={time.time() - t0:4.0f}s")
            print_cluster("    ")
            stop.wait(1.0)

    def one(i):
        seat = (i % args.seats) + 1          # spread over all seats, then repeat (409s still count as load)
        code, _, lat, red, ret = post("/book", {
            "requestId": str(uuid.uuid4()), "eventId": event,
            "seatId": seat, "userId": f"user{i}"}, node_id=nodes[i % len(nodes)])
        with lock:
            results.append((code, lat, red, ret))

    watcher = threading.Thread(target=watch, daemon=True)
    watcher.start()
    print(f"Sending {args.rate} req/s to {event} for {args.seconds}s ({total} requests)...")
    start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=args.workers) as ex:
        for i in range(total):
            target = start + i / args.rate     # fixed schedule -> steady rate
            delay = target - time.perf_counter()
            if delay > 0:
                time.sleep(delay)
            ex.submit(one, i)
    elapsed = time.perf_counter() - start

    print(f"Burst finished. Watching {args.after}s more for the merge...")
    time.sleep(args.after)
    stop.set()
    watcher.join()
    out = summarize(results, elapsed)
    out.update(mode="burst", event=event, targetRate=args.rate)
    return out


def run_latency(args):
    """Benchmark: one client, sequential bookings of free seats."""
    event = args.event or f"LAT-{uuid.uuid4().hex[:4]}"
    if not create_event(event, args.count):
        return None
    results = []
    start = time.perf_counter()
    for i in range(args.count):
        code, _, lat, red, ret = post("/book", {
            "requestId": str(uuid.uuid4()), "eventId": event,
            "seatId": i + 1, "userId": f"user{i}"}, node_id=args.node)
        results.append((code, lat, red, ret))
    elapsed = time.perf_counter() - start
    out = summarize(results, elapsed)
    out.update(mode="latency", event=event, startNode=args.node)
    return out


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="mode", required=True)

    r = sub.add_parser("race", help="scenario 1: many clients, one seat")
    r.add_argument("--clients", type=int, default=20)
    r.add_argument("--seat", type=int, default=1)
    r.add_argument("--event", help="event id (default: a new RACE-xxxx event)")

    b = sub.add_parser("burst", help="scenario 2: high load to trigger split, then merge")
    b.add_argument("--rate", type=float, default=30, help="requests per second")
    b.add_argument("--seconds", type=float, default=20)
    b.add_argument("--after", type=float, default=15, help="seconds to keep watching after the burst")
    b.add_argument("--seats", type=int, default=100)
    b.add_argument("--workers", type=int, default=50)
    b.add_argument("--event", help="event id (default: a new HOT-xxxx event)")

    lt = sub.add_parser("latency", help="benchmark: sequential bookings")
    lt.add_argument("--count", type=int, default=100)
    lt.add_argument("--node", type=int, default=1, help="node the client talks to first")
    lt.add_argument("--event", help="event id (default: a new LAT-xxxx event)")

    for sp in (r, b, lt):
        sp.add_argument("--out", help="save the summary as JSON to this file")

    args = p.parse_args()
    out = {"race": run_race, "burst": run_burst, "latency": run_latency}[args.mode](args)
    if out and args.out:
        with open(args.out, "w") as f:
            json.dump(out, f, indent=2)
        print(f"Saved to {args.out}")


if __name__ == "__main__":
    main()
