"""End-to-end test of the data layer on 3 local nodes (owner: Mariam).

Run from the project root on your Mac:
    python3 data/test_data.py

It starts 3 nodes with LOCAL=1, checks booking, conflicts, redirects,
dedup, cancel, replication to the backup, the cluster view, restart
persistence and block transfer, then stops everything.
"""
import os
import subprocess
import sys
import time
import uuid

import requests

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
os.environ["LOCAL"] = "1"
os.chdir(ROOT)

URL = {1: "http://127.0.0.1:5001", 2: "http://127.0.0.1:5002", 3: "http://127.0.0.1:5003"}
procs = {}
failures = 0


def check(name, condition, detail=""):
    global failures
    print(("PASS  " if condition else "FAIL  ") + name + (f"   ({detail})" if not condition else ""))
    if not condition:
        failures += 1


def rid():
    return str(uuid.uuid4())


def post(node, path, payload):
    r = requests.post(URL[node] + path, json=payload, timeout=5, allow_redirects=False)
    return r.status_code, r.json()


def start(node_id):
    procs[node_id] = subprocess.Popen(
        [sys.executable, "node.py", "--id", str(node_id)],
        stdout=open(f"logs/stdout_node{node_id}.txt", "w"), stderr=subprocess.STDOUT)


def stop(node_id):
    procs[node_id].terminate()
    procs[node_id].wait()


def wait_up(node_id):
    for _ in range(50):
        try:
            requests.get(URL[node_id] + "/status", timeout=0.5)
            return
        except requests.RequestException:
            time.sleep(0.1)
    raise RuntimeError(f"node {node_id} did not start")


def clean_state():
    for n in (1, 2, 3, 99):
        for suffix in ("", ".tmp"):
            path = os.path.join("data", f"state_node{n}.json{suffix}")
            if os.path.exists(path):
                os.remove(path)


def main():
    clean_state()
    os.makedirs("logs", exist_ok=True)
    for n in (1, 2, 3):
        start(n)
    for n in (1, 2, 3):
        wait_up(n)

    try:
        st, _ = post(3, "/events/create", {"requestId": rid(), "eventId": "E1", "name": "Concert", "totalSeats": 10})
        check("create event", st == 200)
        time.sleep(0.5)   # let the ownership change reach every node

        # Read who owns / backs up each seat from the real ownership map,
        # so the test works whatever owner Aymane's coordinator chooses.
        def where(seat):
            m = requests.get(URL[1] + "/map", timeout=3).json()
            for block in m["events"]["E1"]:
                if block["seats"][0] <= seat <= block["seats"][1]:
                    return block["owner"], block["backup"]
            raise RuntimeError(f"seat {seat} not in map: {m}")

        owner, backup = where(7)
        other = next(n for n in (1, 2, 3) if n != owner)
        print(f"      (seat 7: owner node {owner}, backup node {backup})")

        st, body = post(other, "/book", {"requestId": rid(), "eventId": "E1", "seatId": 7, "userId": "alice"})
        check("non-owner redirects with 307", st == 307 and body.get("owner") == owner, body)

        r1 = rid()
        st, body = post(owner, "/book", {"requestId": r1, "eventId": "E1", "seatId": 7, "userId": "alice"})
        check("owner books seat", st == 200 and body.get("bookingId", "").startswith("E1-7-"), body)
        booking_id = body.get("bookingId")

        st, body2 = post(owner, "/book", {"requestId": r1, "eventId": "E1", "seatId": 7, "userId": "alice"})
        check("same requestId returns same answer (dedup)", st == 200 and body2 == body, body2)

        st, _ = post(owner, "/book", {"requestId": rid(), "eventId": "E1", "seatId": 7, "userId": "bob"})
        check("second booking of same seat -> 409", st == 409)

        st, _ = post(owner, "/book", {"requestId": rid(), "eventId": "E1", "seatId": 99, "userId": "bob"})
        check("unknown seat -> 404", st == 404)

        st, _ = post(owner, "/book", {"requestId": rid(), "eventId": "E1"})
        check("missing seatId -> 400", st == 400)

        if backup != owner:
            copy = requests.get(URL[backup] + "/data/local_events", timeout=3).json()
            check(f"backup (node {backup}) has the replicated booking",
                  booking_id is not None and copy["seats"].get("E1:7") == booking_id, copy["seats"].get("E1:7"))

        viewer = next(n for n in (1, 2, 3) if n not in (owner, backup)) if backup != owner else other
        view = requests.get(URL[viewer] + "/events?scope=cluster", timeout=3).json()["events"]["E1"]
        check(f"cluster view from node {viewer} shows seat 7 taken", 7 not in view["freeSeats"] and view["booked"] == 1, view)

        st, body = post(other, "/cancel", {"requestId": rid(), "bookingId": booking_id})
        check("cancel on non-owner redirects", st == 307 and body.get("owner") == owner, body)
        st, _ = post(owner, "/cancel", {"requestId": rid(), "bookingId": booking_id})
        check("owner cancels booking", st == 200)
        if backup != owner:
            copy = requests.get(URL[backup] + "/data/local_events", timeout=3).json()
            check("cancel replicated to backup", copy["seats"].get("E1:7") is None)

        st, _ = post(owner, "/cancel", {"requestId": rid(), "bookingId": "nonsense"})
        check("cancel of malformed booking id -> 404", st == 404)

        # Race: 20 clients for the same seat at once
        o5, _ = where(5)
        from concurrent.futures import ThreadPoolExecutor
        with ThreadPoolExecutor(max_workers=20) as ex:
            codes = list(ex.map(lambda i: post(o5, "/book", {"requestId": rid(), "eventId": "E1",
                                                             "seatId": 5, "userId": f"u{i}"})[0], range(20)))
        check("race: exactly one of 20 wins seat 5", codes.count(200) == 1 and codes.count(409) == 19, codes)

        # Persistence across restart of the seat's owner (checks its own data)
        o3, _ = where(3)
        st, body = post(o3, "/book", {"requestId": rid(), "eventId": "E1", "seatId": 3, "userId": "carol"})
        stop(o3)
        start(o3)
        wait_up(o3)
        after = requests.get(URL[o3] + "/data/local_events", timeout=3).json()
        check("booking survives node restart (snapshot reloaded)",
              body.get("bookingId") is not None and after["seats"].get("E1:3") == body.get("bookingId"),
              after["seats"].get("E1:3"))

        # Block transfer (what Aymane's 2PC will call), tested in this process
        import config
        config.set_my_id(99)
        from data import store, transfer
        store.create_event("E2", "Talk", 10)
        store.book(rid(), "E2", 6, "erin")
        ok = transfer.send_block(2, "E2", [6, 10])
        check("send_block: node 2 acknowledged the block", ok)
        st, _ = store.book(rid(), "E2", 8, "frank")
        check("frozen block answers 503", st == 503)
        node2 = requests.get(URL[2] + "/data/local_events", timeout=3).json()
        check("node 2 received seats 6-10 with the booking",
              all(f"E2:{s}" in node2["seats"] for s in range(6, 11)) and node2["seats"]["E2:6"] is not None)
        store.drop_block("E2", [6, 10])
        check("drop_block removes the seats", ("E2", 6) not in store.seats and ("E2", 5) in store.seats)
        store.export_block("E2", [1, 5])
        store.unfreeze_block("E2", [1, 5])
        st, _ = store.book(rid(), "E2", 2, "gina")
        check("unfreeze_block allows booking again", st == 200)
        check("promote_backup: complete block", store.promote_backup("E2", [1, 5]))
        check("promote_backup: missing block detected", not store.promote_backup("E2", [6, 10]))
    finally:
        for n in procs:
            procs[n].terminate()
        clean_state()

    print(f"\n{'ALL TESTS PASSED' if failures == 0 else str(failures) + ' TEST(S) FAILED'}")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
