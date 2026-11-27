"""Seat/booking state for the blocks this node owns or backs up (owner: Mariam).

STUB: simple in-memory version so others can test end-to-end.
TODO(Mariam): frozen blocks, replication to backup, JSON snapshot on disk,
real export/import/drop/promote, real load stats.
"""
import threading
import time
import uuid
from collections import defaultdict, deque

from flask import jsonify, request

from logger import log

_lock = threading.Lock()
events = {}             # event_id -> {"name", "totalSeats"}
seats = {}              # (event_id, seat_id) -> booking_id or None
bookings = {}           # booking_id -> {"eventId", "seatId", "userId"}
processed = {}          # request_id -> (status, body)   dedup
_requests = defaultdict(deque)   # event_id -> timestamps (for load_stats)


def create_event(event_id, name, total_seats):
    with _lock:
        events[event_id] = {"name": name, "totalSeats": total_seats}
        for s in range(1, total_seats + 1):
            seats[(event_id, s)] = None
    return {"eventId": event_id}


def book(request_id, event_id, seat_id, user_id):
    with _lock:
        if request_id in processed:
            return processed[request_id]
        _requests[event_id].append(time.time())
        if (event_id, seat_id) not in seats:
            result = (404, {"error": "NO_SUCH_SEAT"})
        elif seats[(event_id, seat_id)] is not None:
            result = (409, {"error": "SEAT_TAKEN"})
            log("BOOK_CONFLICT", eventId=event_id, seatId=seat_id)
        else:
            booking_id = str(uuid.uuid4())[:8]
            seats[(event_id, seat_id)] = booking_id
            bookings[booking_id] = {"eventId": event_id, "seatId": seat_id, "userId": user_id}
            result = (200, {"bookingId": booking_id})
            log("BOOK_OK", eventId=event_id, seatId=seat_id, bookingId=booking_id)
        processed[request_id] = result
        return result


def cancel(request_id, booking_id):
    with _lock:
        if request_id in processed:
            return processed[request_id]
        b = bookings.pop(booking_id, None)
        if b is None:
            result = (404, {"error": "NO_SUCH_BOOKING"})
        else:
            seats[(b["eventId"], b["seatId"])] = None
            result = (200, {"cancelled": booking_id})
            log("CANCEL_OK", bookingId=booking_id)
        processed[request_id] = result
        return result


def get_events():
    with _lock:
        out = {}
        for eid, e in events.items():
            free = [s for (ev, s), b in seats.items() if ev == eid and b is None]
            out[eid] = {**e, "freeSeats": sorted(free)}
        return out


def find_booking(booking_id):
    return bookings.get(booking_id)


# ---- used by Aymane's 2PC (TODO Mariam) ----
def export_block(event_id, seat_range):
    return {"eventId": event_id, "seats": seat_range, "seatState": {}, "bookings": {}}


def import_block(data):
    pass


def drop_block(event_id, seat_range):
    pass


def unfreeze_block(event_id, seat_range):
    pass


def promote_backup(event_id, seat_range):
    pass


def load_stats():
    """Requests per second per event over the last 5 seconds."""
    now = time.time()
    with _lock:
        stats = {}
        for eid, q in _requests.items():
            while q and q[0] < now - 5:
                q.popleft()
            stats[eid] = round(len(q) / 5, 1)
        return stats


def register_routes(app):
    @app.post("/data/replicate")
    def replicate():
        # TODO(Mariam): apply op to backup copy
        log("REPLICATE", op=request.get_json(force=True).get("op"))
        return jsonify(ack=True)

    @app.post("/data/transfer")
    def transfer():
        import_block(request.get_json(force=True))
        log("TRANSFER")
        return jsonify(ack=True)
