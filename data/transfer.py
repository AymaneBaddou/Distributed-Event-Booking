"""Moving a seat block to another node (owner: Mariam).

Aymane's 2PC calls these during a SPLIT or MERGE, on the OLD owner:

    on PREPARE:  ok = transfer.send_block(target, event_id, [first, last])
                 vote YES if ok else NO
    on COMMIT:   store.drop_block(event_id, [first, last])
    on ABORT:    store.unfreeze_block(event_id, [first, last])

On FAILOVER, the new owner (the old backup) calls
store.promote_backup(event_id, [first, last]).
"""
import net
from data import store
from logger import log

TRANSFER_TIMEOUT = 3.0   # seconds; blocks can be a few hundred seats


def send_block(target_id, event_id, seat_range):
    """Freeze a block, send it to target_id, return True if it was received.

    The block STAYS FROZEN either way; the 2PC outcome decides what happens
    next (drop on commit, unfreeze on abort).
    """
    data = store.export_block(event_id, seat_range)
    reply = net.send(target_id, "/data/transfer", data, timeout=TRANSFER_TIMEOUT)
    ok = bool(reply and reply.get("ack"))
    log("TRANSFER", direction="out", to=target_id, eventId=event_id,
        seats=list(seat_range), ok=ok)
    return ok


def copy_block(target_id, event_id, seat_range):
    """Send a COPY of a block I keep owning (e.g. to a new backup after
    failover). The block is frozen only while it is being sent."""
    data = store.export_block(event_id, seat_range)
    try:
        reply = net.send(target_id, "/data/transfer", data, timeout=TRANSFER_TIMEOUT)
    finally:
        store.unfreeze_block(event_id, seat_range)
    ok = bool(reply and reply.get("ack"))
    log("TRANSFER", direction="copy", to=target_id, eventId=event_id,
        seats=list(seat_range), ok=ok)
    return ok
