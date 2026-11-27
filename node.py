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
        )

    @app.post("/admin/crash")
    def crash():
        log("CRASH_REQUESTED")
        threading.Timer(0.2, lambda: os._exit(1)).start()
        return jsonify(ok=True)

    @app.post("/admin/partition")
    def partition():
        d = request.get_json(force=True)
        net.set_partition(int(d["peerId"]), bool(d["blocked"]), int(d.get("delayMs", 0)))
        log("PARTITION", peer=d["peerId"], blocked=d["blocked"], delayMs=d.get("delayMs", 0))
        return jsonify(ok=True)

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
