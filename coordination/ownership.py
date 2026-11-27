"""Ownership map + two-phase commit for map changes (owner: Aymane).

STUB: a static map. Mariam can build the data layer against this.
Map format:
    {"version": int,
     "events": {event_id: [{"seats": [first, last], "owner": id, "backup": id}, ...]}}
"""
import threading

from flask import jsonify, request

import config
from logger import log

_lock = threading.Lock()
_map = {"version": 0, "events": {}}


def version():
    return _map["version"]


def get_map():
    with _lock:
        return {"version": _map["version"], "events": dict(_map["events"])}


def lookup(event_id, seat_id):
    """Return {"owner": id, "backup": id} for the block containing seat_id, or None."""
    with _lock:
        for block in _map["events"].get(event_id, []):
            first, last = block["seats"]
            if first <= seat_id <= last:
                return {"owner": block["owner"], "backup": block["backup"]}
    return None


def register_event(event_id, total_seats):
    """STUB: whole event owned by node 1, backup node 2.
    TODO(Aymane): coordinator chooses owner/backup and commits a CREATE change via 2PC.
    """
    with _lock:
        _map["events"][event_id] = [{"seats": [1, total_seats], "owner": 1, "backup": 2}]
        _map["version"] += 1
    log("MAP_COMMIT", change="CREATE", eventId=event_id, version=_map["version"])


def register_routes(app):
    @app.get("/map")
    def get_map_route():
        return jsonify(get_map())

    # TODO(Aymane): real 2PC handlers
    @app.post("/map/split_request")
    def split_request():
        return jsonify(accepted=False)

    @app.post("/map/prepare")
    def prepare():
        d = request.get_json(force=True)
        log("MAP_PREPARE", txId=d.get("txId"))
        return jsonify(vote="YES")

    @app.post("/map/commit")
    def commit():
        return jsonify(ok=True)

    @app.post("/map/abort")
    def abort():
        return jsonify(ok=True)
