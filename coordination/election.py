"""Bully leader election + heartbeats + failure detection (owner: Aymane).

STUB: pretends all nodes are alive and the highest id is coordinator.
Replace bodies with the real Bully algorithm; keep the signatures.
"""
from flask import jsonify, request

import config
from logger import log


def start():
    """TODO(Aymane): start heartbeat + failure-detection threads, run first election."""
    pass


def coordinator_id():
    """TODO(Aymane): return the currently elected coordinator."""
    return max(config.NODES)


def alive_nodes():
    """TODO(Aymane): nodes heard from within FAILURE_TIMEOUT."""
    return set(config.NODES)


def register_routes(app):
    @app.post("/election/election")
    def on_election():
        d = request.get_json(force=True)
        log("ELECTION_MSG", sender=d.get("from"))
        return jsonify(answer=True)

    @app.post("/election/coordinator")
    def on_coordinator():
        d = request.get_json(force=True)
        log("COORDINATOR_ELECTED", coordinator=d.get("coordinatorId"))
        return jsonify(ok=True)

    @app.post("/election/heartbeat")
    def on_heartbeat():
        return jsonify(ok=True)
