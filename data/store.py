"""Seat and booking state for the seat blocks this node owns or backs up.

Owner: Mariam (data layer).

Main ideas
----------
* Every node keeps the same four tables below. The OWNERSHIP MAP (Aymane's
  coordination layer) decides which node is allowed to answer for a seat;
  this module only stores data and applies operations.
* A backup keeps its copy of a block in the SAME tables as the owner. So when
  the owner dies, the backup already holds the data and promote_backup()
  only has to check it.
* Booking ids contain their event and seat ("E1-7-a3f9c2"), so a cancel can
  be routed to the right block from the booking id alone.
* All reads and writes happen under _lock, because Flask serves each request
  in its own thread (two clients booking the same seat at the same moment
  must be serialized - this is what prevents double booking).
* After every change the tables are written to data/state_node<ID>.json and
  loaded again at start, so a restarted node keeps its data.
"""
import json
import os
import threading
import time
import uuid
from collections import defaultdict, deque

from flask import jsonify, request

import config
from logger import log

# ---------------------------------------------------------------------------
# State (one copy per node process)
# ---------------------------------------------------------------------------
_lock = threading.RLock()        # re-entrant: _save() is called while holding it

events = {}      # event_id -> {"name": str, "totalSeats": int}
seats = {}       # (event_id, seat_id) -> booking_id, or None when the seat is free
bookings = {}    # booking_id -> {"eventId", "seatId", "userId"}
processed = {}   # request_id -> (status, body): answers already given (dedup)

_frozen = set()                  # {(event_id, first_seat, last_seat)} being moved
_requests = defaultdict(deque)   # event_id -> arrival timestamps (for load_stats)

LOAD_WINDOW = 5.0                # seconds used by load_stats()


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------
def _state_file():
    return os.path.join(os.path.dirname(os.path.abspath(__file__)),
                        f"state_node{config.MY_ID}.json")


def _seat_key(event_id, seat_id):
    """("E1", 7) -> "E1:7"  (JSON keys must be strings)."""
    return f"{event_id}:{seat_id}"


def _parse_seat_key(key):
    """"E1:7" -> ("E1", 7). rsplit keeps event ids that contain ':' working."""
    event_id, seat_id = key.rsplit(":", 1)
    return event_id, int(seat_id)


def _in_range(seat_id, seat_range):
    first, last = seat_range
    return first <= seat_id <= last


def _is_frozen(event_id, seat_id):
    return any(e == event_id and a <= seat_id <= b for (e, a, b) in _frozen)


def _new_booking_id(event_id, seat_id):
    return f"{event_id}-{seat_id}-{uuid.uuid4().hex[:6]}"


def booking_location(booking_id):
    """Return (event_id, seat_id) encoded in a booking id, or None if malformed.

    Used by api.py to route a cancel to the owner of the seat.
    """
    try:
        event_id, seat_id, _ = booking_id.rsplit("-", 2)
        return event_id, int(seat_id)
    except (ValueError, AttributeError):
        return None


def _save():
    """Write all tables to disk. Caller must hold _lock."""
    state = {
        "events": events,
        "seats": {_seat_key(e, s): b for (e, s), b in seats.items()},
        "bookings": bookings,
        "processed": {rid: [st, body] for rid, (st, body) in processed.items()},
    }
    tmp = _state_file() + ".tmp"
    with open(tmp, "w") as f:
        json.dump(state, f)
    os.replace(tmp, _state_file())   # atomic: never leaves a half-written file


def _load():
    """Load the tables from disk if a snapshot exists (node restart)."""
    path = _state_file()
    if not os.path.exists(path):
        return
    with open(path) as f:
        state = json.load(f)
    with _lock:
        events.update(state.get("events", {}))
        seats.update({_parse_seat_key(k): b for k, b in state.get("seats", {}).items()})
        bookings.update(state.get("bookings", {}))
        processed.update({rid: (st, body) for rid, (st, body) in state.get("processed", {}).items()})
    log("STATE_LOADED", events=len(events), seats=len(seats), bookings=len(bookings))


# ---------------------------------------------------------------------------
# Client operations (called by api.py on the OWNER of the seat)
# ---------------------------------------------------------------------------
def create_event(event_id, name, total_seats):
    """Add an event with all seats free. Calling it twice is harmless."""
    with _lock:
        if event_id not in events:
            events[event_id] = {"name": name, "totalSeats": total_seats}
            for s in range(1, total_seats + 1):
                seats.setdefault((event_id, s), None)
            _save()
            log("EVENT_CREATED", eventId=event_id, totalSeats=total_seats)
    return {"eventId": event_id}


def book(request_id, event_id, seat_id, user_id):
    """Book one seat. Returns (http_status, body).

    200 {bookingId}   booked
    409 SEAT_TAKEN    someone already has it
    404 NO_SUCH_SEAT  unknown event or seat
    503 BLOCK_FROZEN  block is being moved to another node, retry shortly
    """
    with _lock:
        if request_id in processed:                 # same request seen before
            return processed[request_id]
        if _is_frozen(event_id, seat_id):           # not stored: retry must work
            return 503, {"error": "BLOCK_FROZEN"}
        _requests[event_id].append(time.time())

        if (event_id, seat_id) not in seats:
            result = (404, {"error": "NO_SUCH_SEAT"})
        elif seats[(event_id, seat_id)] is not None:
            result = (409, {"error": "SEAT_TAKEN"})
            log("BOOK_CONFLICT", eventId=event_id, seatId=seat_id, requestId=request_id)
        else:
            booking_id = _new_booking_id(event_id, seat_id)
            seats[(event_id, seat_id)] = booking_id
            bookings[booking_id] = {"eventId": event_id, "seatId": seat_id, "userId": user_id}
            result = (200, {"bookingId": booking_id})
            log("BOOK_OK", eventId=event_id, seatId=seat_id, bookingId=booking_id, userId=user_id)

        processed[request_id] = result
        _save()
        return result


def cancel(request_id, booking_id):
    """Cancel a booking. Returns (http_status, body): 200, 404 or 503."""
    with _lock:
        if request_id in processed:
            return processed[request_id]
        loc = booking_location(booking_id)
        if loc and _is_frozen(*loc):
            return 503, {"error": "BLOCK_FROZEN"}
        if loc:
            _requests[loc[0]].append(time.time())

        b = bookings.pop(booking_id, None)
        if b is None:
            result = (404, {"error": "NO_SUCH_BOOKING"})
        else:
            seats[(b["eventId"], b["seatId"])] = None
            result = (200, {"cancelled": booking_id})
            log("CANCEL_OK", bookingId=booking_id, eventId=b["eventId"], seatId=b["seatId"])

        processed[request_id] = result
        _save()
        return result


def get_events():
    """This node's local view: each event with the seats it holds as free."""
    with _lock:
        out = {}
        for eid, e in events.items():
            free = sorted(s for (ev, s), b in seats.items() if ev == eid and b is None)
            out[eid] = {**e, "freeSeats": free}
        return out


def local_seat_state():
    """Raw seat table of this node, used to build the cluster-wide view."""
    with _lock:
        return {
            "events": dict(events),
            "seats": {_seat_key(e, s): b for (e, s), b in seats.items()},
        }


# ---------------------------------------------------------------------------
# Replication (backup side)
# ---------------------------------------------------------------------------
def apply_replica(op):
    """Apply an operation the owner already performed (primary-backup).

    No ownership or frozen check: the owner already decided. Idempotent, so a
    repeated replicate message changes nothing.
    op = {"op": "CREATE", eventId, name, totalSeats}
       | {"op": "BOOK", requestId, eventId, seatId, userId, bookingId}
       | {"op": "CANCEL", requestId, bookingId}
    """
    kind = op.get("op")
    with _lock:
        if kind == "CREATE":
            create_event(op["eventId"], op.get("name", ""), int(op["totalSeats"]))
        elif kind == "BOOK":
            key = (op["eventId"], int(op["seatId"]))
            seats[key] = op["bookingId"]
            bookings[op["bookingId"]] = {"eventId": op["eventId"], "seatId": int(op["seatId"]),
                                         "userId": op.get("userId")}
            processed[op["requestId"]] = (200, {"bookingId": op["bookingId"]})
        elif kind == "CANCEL":
            b = bookings.pop(op["bookingId"], None)
            if b:
                seats[(b["eventId"], b["seatId"])] = None
            processed[op["requestId"]] = (200, {"cancelled": op["bookingId"]})
        else:
            return False
        _save()
    log("REPLICA_APPLIED", op=kind, eventId=op.get("eventId"), bookingId=op.get("bookingId"))
    return True


# ---------------------------------------------------------------------------
# Block moves (called by Aymane's 2PC during SPLIT / MERGE / FAILOVER)
# ---------------------------------------------------------------------------
def export_block(event_id, seat_range):
    """FREEZE seats [first, last] of an event and return their data.

    While frozen, book/cancel on those seats answer 503 BLOCK_FROZEN.
    After the 2PC: COMMIT -> drop_block(), ABORT -> unfreeze_block().
    """
    first, last = seat_range
    with _lock:
        _frozen.add((event_id, first, last))
        seat_state = {str(s): b for (e, s), b in seats.items()
                      if e == event_id and first <= s <= last}
        block_bookings = {bid: b for bid, b in bookings.items()
                          if b["eventId"] == event_id and first <= b["seatId"] <= last}
        meta = events.get(event_id, {"name": "", "totalSeats": last})
    log("BLOCK_FROZEN", eventId=event_id, seats=[first, last], booked=len(block_bookings))
    return {"eventId": event_id, "name": meta["name"], "totalSeats": meta["totalSeats"],
            "seats": [first, last], "seatState": seat_state, "bookings": block_bookings}


def import_block(data):
    """Load a block received from another node (the new owner's side)."""
    event_id = data["eventId"]
    with _lock:
        events.setdefault(event_id, {"name": data.get("name", ""),
                                     "totalSeats": data.get("totalSeats", 0)})
        for s, b in data.get("seatState", {}).items():
            seats[(event_id, int(s))] = b
        for bid, b in data.get("bookings", {}).items():
            bookings[bid] = {"eventId": b["eventId"], "seatId": int(b["seatId"]),
                             "userId": b.get("userId")}
        _save()
    log("TRANSFER", direction="in", eventId=event_id, seats=data.get("seats"),
        booked=len(data.get("bookings", {})))
    return True


def drop_block(event_id, seat_range):
    """Delete seats [first, last] and their bookings (old owner, after COMMIT)."""
    first, last = seat_range
    with _lock:
        for key in [k for k in seats if k[0] == event_id and first <= k[1] <= last]:
            del seats[key]
        for bid in [bid for bid, b in bookings.items()
                    if b["eventId"] == event_id and first <= b["seatId"] <= last]:
            del bookings[bid]
        _frozen.discard((event_id, first, last))
        _save()
    log("BLOCK_DROPPED", eventId=event_id, seats=[first, last])


def unfreeze_block(event_id, seat_range):
    """Allow bookings again on a block whose move was aborted."""
    first, last = seat_range
    with _lock:
        _frozen.discard((event_id, first, last))
    log("BLOCK_UNFROZEN", eventId=event_id, seats=[first, last])


def promote_backup(event_id, seat_range):
    """This node's backup copy becomes the owned copy (owner died).

    The backup already stores its data in the same tables, so nothing has to
    be copied; we only check the data is here. Returns True if complete.
    """
    first, last = seat_range
    with _lock:
        missing = [s for s in range(first, last + 1) if (event_id, s) not in seats]
        _frozen.discard((event_id, first, last))
    ok = not missing
    log("FAILOVER", role="promoted", eventId=event_id, seats=[first, last],
        complete=ok, missingSeats=len(missing))
    return ok


def load_stats():
    """Requests per second per event over the last LOAD_WINDOW seconds."""
    now = time.time()
    with _lock:
        stats = {}
        for eid, q in _requests.items():
            while q and q[0] < now - LOAD_WINDOW:
                q.popleft()
            stats[eid] = round(len(q) / LOAD_WINDOW, 1)
        return stats


# ---------------------------------------------------------------------------
# Node-to-node endpoints of the data layer
# ---------------------------------------------------------------------------
def register_routes(app):
    @app.post("/data/replicate")
    def replicate_route():
        op = request.get_json(force=True)
        ok = apply_replica(op)
        return jsonify(ack=ok), (200 if ok else 400)

    @app.post("/data/transfer")
    def transfer_route():
        ok = import_block(request.get_json(force=True))
        return jsonify(ack=ok)

    @app.get("/data/local_events")
    def local_events_route():
        return jsonify(local_seat_state())


# Load the snapshot once, when node.py imports this module (MY_ID is set by then).
if config.MY_ID is not None:
    _load()
