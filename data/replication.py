import config
import net
from logger import log

REPLICATE_TIMEOUT = 1.0   # seconds


def replicate(backup_id, op):
    """Send one operation to the backup. Returns True if it acknowledged."""
    if backup_id is None or backup_id == config.MY_ID:
        return True                         
    reply = net.send(backup_id, "/data/replicate", op, timeout=REPLICATE_TIMEOUT)
    if reply and reply.get("ack"):
        log("REPLICATE", to=backup_id, op=op.get("op"),
            eventId=op.get("eventId"), bookingId=op.get("bookingId"))
        return True
    log("REPLICATE_FAILED", to=backup_id, op=op.get("op"),
        eventId=op.get("eventId"), bookingId=op.get("bookingId"))
    return False
