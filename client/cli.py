"""Tiny CLI client (owner: Salma). Follows 307 redirects to the owner.

Examples:
    LOCAL=1 python3 client/cli.py create E1 100
    LOCAL=1 python3 client/cli.py book E1 7 alice
    LOCAL=1 python3 client/cli.py events
    LOCAL=1 python3 client/cli.py status 2
"""
import os
import sys
import uuid

import requests

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import config  # noqa: E402


def url(node_id, path):
    host, port = config.NODES[node_id]
    return f"http://{host}:{port}{path}"


def post(path, payload, node_id=1):
    r = requests.post(url(node_id, path), json=payload, timeout=3)
    if r.status_code == 307:                      # wrong node -> go to owner
        owner = r.json()["owner"]
        print(f"  redirected to node {owner}")
        r = requests.post(url(owner, path), json=payload, timeout=3)
    return r.status_code, r.json()


def main():
    cmd, args = sys.argv[1], sys.argv[2:]
    rid = str(uuid.uuid4())
    if cmd == "create":
        print(post("/events/create", {"requestId": rid, "eventId": args[0],
                                      "name": args[0], "totalSeats": int(args[1])}))
    elif cmd == "book":
        node = int(args[3]) if len(args) > 3 else 2   # start at node 2 to show redirects
        print(post("/book", {"requestId": rid, "eventId": args[0],
                             "seatId": int(args[1]), "userId": args[2]}, node))
    elif cmd == "cancel":
        print(post("/cancel", {"requestId": rid, "bookingId": args[0]}))
    elif cmd == "events":
        print(requests.get(url(1, "/events"), timeout=3).json())
    elif cmd == "status":
        print(requests.get(url(int(args[0]), "/status"), timeout=3).json())


if __name__ == "__main__":
    main()
