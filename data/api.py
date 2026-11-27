"""Client-facing endpoints (owner: Mariam).

Checks ownership before handling a write; redirects (307) to the owner otherwise.
"""
from flask import jsonify, request

import config
import net
from coordination import ownership
from data import store
from logger import log


def _redirect(owner):
    host, port = config.NODES[owner]
    log("REDIRECT", to=owner)
    return jsonify(owner=owner, ownerAddr=f"http://{host}:{port}",
                   mapVersion=ownership.version()), 307


def register_routes(app):
    @app.post("/events/create")
    def create():
        d = request.get_json(force=True)
        res = store.create_event(d["eventId"], d.get("name", ""), int(d["totalSeats"]))
        ownership.register_event(d["eventId"], int(d["totalSeats"]))
        # STUB: tell the other nodes too, so every map knows the event.
        # TODO(Aymane/Mariam): replace with a CREATE change committed via 2PC.
        if not d.get("fromPeer"):
            net.broadcast("/events/create", {**d, "fromPeer": True})
        return jsonify(res)

    @app.post("/book")
    def book():
        d = request.get_json(force=True)
        where = ownership.lookup(d["eventId"], int(d["seatId"]))
        if where is None:
            return jsonify(error="NO_SUCH_SEAT"), 404
        if where["owner"] != config.MY_ID:
            return _redirect(where["owner"])
        status, body = store.book(d["requestId"], d["eventId"], int(d["seatId"]), d.get("userId"))
        # TODO(Mariam): replicate to where["backup"] before answering 200
        return jsonify(body), status

    @app.post("/cancel")
    def cancel():
        d = request.get_json(force=True)
        # TODO(Mariam): find which block the booking is in and redirect if not owner
        status, body = store.cancel(d["requestId"], d["bookingId"])
        return jsonify(body), status

    @app.get("/events")
    def events():
        return jsonify(events=store.get_events())
