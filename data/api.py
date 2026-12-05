"""Client-facing endpoints (owner: Mariam).

Every write is handled only by the OWNER of the seat's block (from Aymane's
ownership map). Any other node answers 307 with the owner's address, and the
client retries there. After a successful change the owner replicates it to the
block's backup BEFORE answering the client.

Endpoints
---------
POST /events/create   {requestId, eventId, name, totalSeats}
POST /book            {requestId, eventId, seatId, userId}
POST /cancel          {requestId, bookingId}
GET  /events          ?scope=local (default, this node's copy)
                      ?scope=cluster (each seat read from its current owner)
"""
from flask import jsonify, request

import config
import net
from coordination import election, ownership
from data import store
from data.replication import replicate
from logger import log


def _redirect(owner):
    host, port = config.NODES[owner]
    log("REDIRECT", to=owner, path=request.path)
    return jsonify(owner=owner, ownerAddr=f"http://{host}:{port}",
                   mapVersion=ownership.version()), 307


MAJORITY = len(config.NODES) // 2 + 1   # 2 of 3 nodes


def _has_quorum():
    """True if this node can see a majority of the cluster (itself included).

    A node cut off from the majority must not accept writes: the majority side
    may already have moved its seats to another node (failover), and accepting
    a booking here could sell the same seat twice (split brain).
    """
    alive = set(election.alive_nodes()) | {config.MY_ID}
    return len(alive) >= MAJORITY


def _no_quorum():
    log("NO_QUORUM", path=request.path, alive=sorted(election.alive_nodes()))
    return jsonify(error="NO_QUORUM", detail="node cannot see a majority of the cluster"), 503


def _bad_request(msg):
    return jsonify(error="BAD_REQUEST", detail=msg), 400


def _cluster_view():
    """Build the event list by reading every seat from the node that owns it."""
    states = {config.MY_ID: store.local_seat_state()}
    for n in config.peers():
        reply = net.send(n, "/data/local_events", method="GET")
        if reply is not None:
            states[n] = reply

    all_events = {}
    for st in states.values():
        all_events.update(st.get("events", {}))

    out = {}
    for eid, meta in all_events.items():
        free, booked, unavailable = [], 0, []
        for s in range(1, int(meta["totalSeats"]) + 1):
            where = ownership.lookup(eid, s)
            key = f"{eid}:{s}"
            value, found = None, False
            for node in ([where["owner"], where["backup"]] if where else []):
                seat_table = states.get(node, {}).get("seats", {})
                if key in seat_table:
                    value, found = seat_table[key], True
                    break
            if not found:
                unavailable.append(s)
            elif value is None:
                free.append(s)
            else:
                booked += 1
        out[eid] = {**meta, "freeSeats": free, "booked": booked,
                    "unavailableSeats": unavailable}
    return out


def register_routes(app):
    @app.post("/events/create")
    def create():
        d = request.get_json(force=True)
        try:
            event_id, total = d["eventId"], int(d["totalSeats"])
        except (KeyError, ValueError, TypeError):
            return _bad_request("need eventId and integer totalSeats")
        name = d.get("name", event_id)

        if d.get("fromPeer"):
            # Another node created the event and is telling us about it.
            # Only register it in the map if our map does not know it yet
            # (with Aymane's 2PC CREATE the map is already updated).
            if ownership.lookup(event_id, 1) is None:
                ownership.register_event(event_id, total)
            store.create_event(event_id, name, total)
            return jsonify(eventId=event_id)

        if not _has_quorum():
            return _no_quorum()
        ownership.register_event(event_id, total)
        result = store.create_event(event_id, name, total)
        # Every node learns the event; seat data is authoritative only on
        # the owner and backup of each block.
        net.broadcast("/events/create", {**d, "name": name, "fromPeer": True})
        return jsonify(result)

    @app.post("/book")
    def book():
        d = request.get_json(force=True)
        try:
            request_id, event_id, seat_id = d["requestId"], d["eventId"], int(d["seatId"])
        except (KeyError, ValueError, TypeError):
            return _bad_request("need requestId, eventId and integer seatId")
        user_id = d.get("userId")
        if not _has_quorum():
            return _no_quorum()

        where = ownership.lookup(event_id, seat_id)
        if where is None:
            return jsonify(error="NO_SUCH_SEAT"), 404
        if where["owner"] != config.MY_ID:
            return _redirect(where["owner"])

        status, body = store.book(request_id, event_id, seat_id, user_id)
        if status == 200:
            # Backup must have the booking before the client is told "yes".
            replicate(where["backup"], {"op": "BOOK", "requestId": request_id,
                                        "eventId": event_id, "seatId": seat_id,
                                        "userId": user_id, "bookingId": body["bookingId"]})
        return jsonify(body), status

    @app.post("/cancel")
    def cancel():
        d = request.get_json(force=True)
        request_id, booking_id = d.get("requestId"), d.get("bookingId")
        if not request_id or not booking_id:
            return _bad_request("need requestId and bookingId")
        if not _has_quorum():
            return _no_quorum()

        loc = store.booking_location(booking_id)        # "E1-7-ab12cd" -> ("E1", 7)
        if loc is None:
            return jsonify(error="NO_SUCH_BOOKING"), 404
        where = ownership.lookup(*loc)
        if where is None:
            return jsonify(error="NO_SUCH_BOOKING"), 404
        if where["owner"] != config.MY_ID:
            return _redirect(where["owner"])

        status, body = store.cancel(request_id, booking_id)
        if status == 200:
            replicate(where["backup"], {"op": "CANCEL", "requestId": request_id,
                                        "eventId": loc[0], "bookingId": booking_id})
        return jsonify(body), status

    @app.get("/events")
    def events():
        if request.args.get("scope") == "cluster":
            return jsonify(scope="cluster", events=_cluster_view())
        return jsonify(scope="local", events=store.get_events())
