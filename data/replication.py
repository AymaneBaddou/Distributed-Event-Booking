"""Primary-backup replication, owner side (owner: Mariam).

The owner of a seat block calls replicate() after every successful change and
answers the client only after it returns. The backup applies the same
operation with store.apply_replica() (endpoint POST /data/replicate).

Design decision (document in the report): if the backup cannot be reached,
the owner still confirms the booking and logs REPLICATE_FAILED. We choose
availability over waiting; the coordinator will notice the dead backup and
assign a new one. The risk - owner and backup dying in the same moment - is
discussed in the report.
"""
import config
import net
from logger import log

REPLICATE_TIMEOUT = 1.0   # seconds


def replicate(backup_id, op):
    """Send one operation to the backup. Returns True if it acknowledged."""
    if backup_id is None or backup_id == config.MY_ID:
        return True                          # no separate backup: nothing to do
    reply = net.send(backup_id, "/data/replicate", op, timeout=REPLICATE_TIMEOUT)
    if reply and reply.get("ack"):
        log("REPLICATE", to=backup_id, op=op.get("op"),
            eventId=op.get("eventId"), bookingId=op.get("bookingId"))
        return True
    log("REPLICATE_FAILED", to=backup_id, op=op.get("op"),
        eventId=op.get("eventId"), bookingId=op.get("bookingId"))
    return False
