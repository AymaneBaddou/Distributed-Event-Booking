"""Node entrypoint (owner: Salma).

Usage:
    LOCAL=1 python3 node.py --id 1      # local testing
    python3 node.py --id 1              # on svm-11
"""
import argparse
import os
import threading

from flask import Flask, jsonify, request

import config
import net
from logger import log


def build_app():
    # Imported after MY_ID is set so modules can read it
    from coordination import election, ownership, balancer
    from data import store, api

    app = Flask(__name__)

    @app.before_request
    def drop_partitioned_peers():
        """Simulated partition, incoming side: reject messages from blocked peers.

        Clients send no X-From-Node header, so they are never blocked.
        """
        sender = request.headers.get("X-From-Node")
        if sender and net.is_blocked(int(sender)):
            resp = jsonify(error="PARTITIONED")
            resp.status_code = 503
            resp.headers["X-Partitioned"] = "1"
            return resp
        return None

    # Each module mounts its own endpoints
    api.register_routes(app)
    store.register_routes(app)
    election.register_routes(app)
    ownership.register_routes(app)

    @app.get("/status")
    def status():
        return jsonify(
            nodeId=config.MY_ID,
            coordinator=election.coordinator_id(),
            alive=sorted(election.alive_nodes()),
            mapVersion=ownership.version(),
            load=store.load_stats(),
            network=net.partition_state(),
        )

    @app.post("/admin/crash")
    def crash():
        """Kill this node immediately (no cleanup), like a power failure."""
        log("CRASH_REQUESTED")
        threading.Timer(0.2, lambda: os._exit(1)).start()
        return jsonify(ok=True)

    @app.post("/admin/partition")
    def partition():
        """Cut / heal / slow the link to one peer, or to all peers.

        Body: {"peerId": 2 | "all", "blocked": true|false, "delayMs": 0}
        One call on a node is enough: it blocks both directions (see net.py).
        """
        d = request.get_json(force=True)
        blocked = bool(d["blocked"])
        delay = int(d.get("delayMs", 0))
        peers = config.peers() if d["peerId"] == "all" else [int(d["peerId"])]
        for p in peers:
            net.set_partition(p, blocked, delay)
        log("PARTITION", peers=peers, blocked=blocked, delayMs=delay)
        return jsonify(ok=True, network=net.partition_state())

    election.start()
    balancer.start()
    return app


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--id", type=int, required=True)
    args = p.parse_args()

    config.set_my_id(args.id)
    host, port = config.NODES[args.id]
    log("NODE_START", port=port, local=config.LOCAL)
    build_app().run(host="0.0.0.0", port=port, threaded=True)