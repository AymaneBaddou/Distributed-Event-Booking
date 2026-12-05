# coordination/ownership.py
"""Ownership map + two-phase commit + failover for map changes (owner: Aymane)."""
import copy
import threading
import time
import uuid
from typing import Optional

from flask import jsonify, request

import config
import logger
import net
from coordination import election
from data import store, transfer

PREPARE_TIMEOUT = 2.5       # Extra room for export_block + /data/transfer
DECISION_TIMEOUT = 1.0      # Timeout for /map/commit and /map/abort
PENDING_EXPIRY = 4.0        # Safety expiry to prevent permanent block freeze on coordinator crash

_lock = threading.RLock()
_2pc_lock = threading.Lock()

_map = {"version": 0, "events": {}}
_pending_tx: dict[str, dict] = {}
_in_flight_keys: set[str] = set()
_rr_counter = 0
_hooks_initialized = False


# ---------------------------------------------------------------------------
# Public contract functions (INTERFACES.md)
# ---------------------------------------------------------------------------

def version() -> int:
    with _lock:
        return _map["version"]


def get_map() -> dict:
    with _lock:
        return {
            "version": _map["version"],
            "events": copy.deepcopy(_map["events"]),
        }


def lookup(event_id: str, seat_id: int) -> Optional[dict]:
    """Return {"owner": id, "backup": id} for the block containing seat_id, or None."""
    with _lock:
        for block in _map["events"].get(event_id, []):
            first, last = block["seats"]
            if first <= seat_id <= last:
                return {"owner": block["owner"], "backup": block["backup"]}
    return None


def register_event(event_id: str, total_seats: int) -> bool:
    """Called by data layer on event creation; commits a CREATE change via 2PC."""
    _ensure_hooks()
    coord = _wait_for_coordinator(timeout=3.0)
    if coord is None:
        return False

    if coord == config.MY_ID:
        return _coordinate_create(event_id, total_seats, preferred_owner=config.MY_ID)

    res = net.send(
        coord,
        "/map/create_request",
        {"eventId": event_id, "totalSeats": total_seats, "preferredOwner": config.MY_ID},
        timeout=4.0,
    )
    return bool(res and res.get("accepted"))


# ---------------------------------------------------------------------------
# Helpers for balancer.py and failover
# ---------------------------------------------------------------------------

def request_split(event_id: str, seats: list[int], from_node: Optional[int] = None) -> bool:
    """Initiates a SPLIT request (locally if coordinator, else via HTTP to coordinator)."""
    _ensure_hooks()
    src = from_node if from_node is not None else config.MY_ID
    coord = _wait_for_coordinator(timeout=2.0)
    if coord is None:
        return False

    if coord == config.MY_ID:
        return _enqueue_split(event_id, seats, src)

    res = net.send(
        coord,
        "/map/split_request",
        {"eventId": event_id, "seats": seats, "from": src},
        timeout=2.0,
    )
    return bool(res and res.get("accepted"))


def request_merge(event_id: str, seats: list[int], from_node: int, to_node: int) -> bool:
    """Initiates a MERGE request (locally if coordinator, else via HTTP to coordinator)."""
    _ensure_hooks()
    coord = _wait_for_coordinator(timeout=2.0)
    if coord is None:
        return False

    if coord == config.MY_ID:
        return _enqueue_merge(event_id, seats, from_node, to_node)

    res = net.send(
        coord,
        "/map/merge_request",
        {"eventId": event_id, "seats": seats, "from": from_node, "to": to_node},
        timeout=2.0,
    )
    return bool(res and res.get("accepted"))


# ---------------------------------------------------------------------------
# Internal node selection & map mutation logic
# ---------------------------------------------------------------------------

def _wait_for_coordinator(timeout: float = 3.0) -> Optional[int]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        coord = election.coordinator_id()
        if coord is not None:
            return coord
        time.sleep(0.1)
    return election.coordinator_id()


def _alive_sorted() -> list[int]:
    alive = sorted(election.alive_nodes())
    if config.MY_ID not in alive:
        alive.append(config.MY_ID)
        alive.sort()
    return alive


def _pick_backup(owner: int, exclude: Optional[set[int]] = None) -> Optional[int]:
    global _rr_counter
    excluded = {owner} | (exclude or set())
    candidates = [nid for nid in _alive_sorted() if nid not in excluded]
    if not candidates:
        return None
    choice = candidates[_rr_counter % len(candidates)]
    _rr_counter += 1
    return choice


def _pick_least_loaded_target(exclude_node: int) -> Optional[int]:
    alive = [nid for nid in _alive_sorted() if nid != exclude_node]
    if not alive:
        return None

    # Query local load stats and prefer the alive peer with lowest load
    try:
        local_stats = store.load_stats() or {}
    except Exception:
        local_stats = {}

    node_load: dict[int, float] = {nid: 0.0 for nid in alive}
    with _lock:
        for ev_id, blocks in _map["events"].items():
            ev_rps = float(local_stats.get(ev_id, 0.0))
            for b in blocks:
                if b["owner"] in node_load:
                    node_load[b["owner"]] += ev_rps

    # Tie-break deterministically by node id
    return min(alive, key=lambda nid: (node_load[nid], nid))


def _validate_change_locked(change: dict) -> bool:
    ctype = change.get("type")
    ev_id = change.get("eventId")
    if not ctype or not ev_id:
        return False

    blocks = _map["events"].get(ev_id, [])

    if ctype == "CREATE":
        return ev_id not in _map["events"] and bool(change.get("blocks"))

    if ctype == "SPLIT":
        seats = change.get("seats")
        src = change.get("from")
        dst = change.get("to")
        if not seats or len(seats) != 2 or src == dst:
            return False
        a, b = seats
        for blk in blocks:
            first, last = blk["seats"]
            if blk["owner"] == src and first <= a <= b <= last:
                return True
        return False

    if ctype == "MERGE":
        seats = change.get("seats")
        src = change.get("from")
        dst = change.get("to")
        if not seats or len(seats) != 2 or src == dst:
            return False
        for blk in blocks:
            if blk["owner"] == src and blk["seats"] == seats:
                return True
        return False

    if ctype == "FAILOVER":
        seats = change.get("seats")
        dead_node = change.get("deadNode")
        if not seats or dead_node is None:
            return False
        for blk in blocks:
            if blk["seats"] == seats and (blk["owner"] == dead_node or blk["backup"] == dead_node):
                return True
        return False

    return False


def _coalesce_blocks(blocks: list[dict]) -> list[dict]:
    """Merges adjacent blocks of the same event that share the exact same owner and backup."""
    if not blocks:
        return []
    ordered = sorted(blocks, key=lambda b: b["seats"][0])
    merged = [copy.deepcopy(ordered[0])]
    for nxt in ordered[1:]:
        prev = merged[-1]
        if (
            prev["seats"][1] + 1 == nxt["seats"][0]
            and prev["owner"] == nxt["owner"]
            and prev["backup"] == nxt["backup"]
        ):
            prev["seats"][1] = nxt["seats"][1]
        else:
            merged.append(copy.deepcopy(nxt))
    return merged


def _apply_change_locked(change: dict, new_version: int) -> None:
    """Mutates _map in-place under _lock."""
    ctype = change["type"]
    ev_id = change["eventId"]

    if ctype == "CREATE":
        _map["events"][ev_id] = copy.deepcopy(change["blocks"])

    elif ctype == "SPLIT":
        a, b = change["seats"]
        src = change["from"]
        dst = change["to"]
        updated_blocks = []
        for blk in _map["events"].get(ev_id, []):
            first, last = blk["seats"]
            if blk["owner"] == src and first <= a <= b <= last:
                if first < a:
                    updated_blocks.append({
                        "seats": [first, a - 1],
                        "owner": src,
                        "backup": blk["backup"],
                    })
                new_backup = src if src != dst else _pick_backup(dst)
                updated_blocks.append({
                    "seats": [a, b],
                    "owner": dst,
                    "backup": new_backup,
                })
                if b < last:
                    updated_blocks.append({
                        "seats": [b + 1, last],
                        "owner": src,
                        "backup": blk["backup"],
                    })
            else:
                updated_blocks.append(copy.deepcopy(blk))
        _map["events"][ev_id] = updated_blocks

    elif ctype == "MERGE":
        seats = change["seats"]
        src = change["from"]
        dst = change["to"]
        updated_blocks = []
        for blk in _map["events"].get(ev_id, []):
            if blk["owner"] == src and blk["seats"] == seats:
                new_backup = change.get("newBackup", blk["backup"])
                updated_blocks.append({
                    "seats": list(seats),
                    "owner": dst,
                    "backup": new_backup,
                })
            else:
                updated_blocks.append(copy.deepcopy(blk))
        _map["events"][ev_id] = _coalesce_blocks(updated_blocks)

    elif ctype == "FAILOVER":
        seats = change["seats"]
        new_owner = change["newOwner"]
        new_backup = change.get("newBackup")
        updated_blocks = []
        for blk in _map["events"].get(ev_id, []):
            if blk["seats"] == seats:
                updated_blocks.append({
                    "seats": list(seats),
                    "owner": new_owner,
                    "backup": new_backup,
                })
            else:
                updated_blocks.append(copy.deepcopy(blk))
        _map["events"][ev_id] = updated_blocks

    _map["version"] = new_version


# ---------------------------------------------------------------------------
# Coordinator 2PC orchestration
# ---------------------------------------------------------------------------

def _run_2pc(change: dict) -> bool:
    """Runs Two-Phase Commit across all alive nodes (must be called on coordinator)."""
    if election.coordinator_id() != config.MY_ID:
        return False

    with _2pc_lock:
        if election.coordinator_id() != config.MY_ID:
            return False

        with _lock:
            if not _validate_change_locked(change):
                return False
            new_version = _map["version"] + 1

        tx_id = f"tx-{config.MY_ID}-{uuid.uuid4().hex[:8]}"
        participants = _alive_sorted()
        prepare_payload = {
            "txId": tx_id,
            "newVersion": new_version,
            "change": change,
        }

        votes: dict[int, bool] = {}
        votes_lock = threading.Lock()

        def ask_participant(pid: int) -> None:
            if pid == config.MY_ID:
                res = _local_prepare(tx_id, new_version, change)
            else:
                res = net.send(pid, "/map/prepare", prepare_payload, timeout=PREPARE_TIMEOUT)
            ok = bool(res and res.get("vote") == "YES")
            with votes_lock:
                votes[pid] = ok

        threads = [
            threading.Thread(target=ask_participant, args=(pid,), daemon=True)
            for pid in participants
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=PREPARE_TIMEOUT + 0.2)

        all_yes = len(votes) == len(participants) and all(votes.values())

        if all_yes:
            for pid in participants:
                if pid == config.MY_ID:
                    _local_commit(tx_id)
                else:
                    net.send(pid, "/map/commit", {"txId": tx_id}, timeout=DECISION_TIMEOUT)
            return True

        for pid in participants:
            if pid == config.MY_ID:
                _local_abort(tx_id)
            else:
                net.send(pid, "/map/abort", {"txId": tx_id}, timeout=DECISION_TIMEOUT)
        return False


def _coordinate_create(event_id: str, total_seats: int, preferred_owner: Optional[int] = None) -> bool:
    global _rr_counter
    alive = _alive_sorted()
    if not alive:
        return False

    if preferred_owner in alive:
        owner = preferred_owner
    else:
        owner = alive[_rr_counter % len(alive)]
        _rr_counter += 1

    backup = _pick_backup(owner)
    blocks = [{"seats": [1, int(total_seats)], "owner": owner, "backup": backup}]
    change = {"type": "CREATE", "eventId": event_id, "blocks": blocks}
    return _run_2pc(change)


def _enqueue_split(event_id: str, seats: list[int], from_node: int) -> bool:
    key = f"SPLIT:{event_id}:{seats[0]}-{seats[1]}"
    with _lock:
        if key in _in_flight_keys:
            return False
        to_node = _pick_least_loaded_target(exclude_node=from_node)
        if to_node is None:
            return False
        change = {
            "type": "SPLIT",
            "eventId": event_id,
            "seats": list(seats),
            "from": from_node,
            "to": to_node,
        }
        if not _validate_change_locked(change):
            return False
        _in_flight_keys.add(key)

    def worker() -> None:
        try:
            _run_2pc(change)
        finally:
            with _lock:
                _in_flight_keys.discard(key)

    threading.Thread(target=worker, daemon=True).start()
    return True


def _enqueue_merge(event_id: str, seats: list[int], from_node: int, to_node: int) -> bool:
    key = f"MERGE:{event_id}:{seats[0]}-{seats[1]}"
    with _lock:
        if key in _in_flight_keys:
            return False
        blk = next((b for b in _map["events"].get(event_id, [])
                    if b["owner"] == from_node and b["seats"] == list(seats)), None)
        if blk is None:
            return False
        # Decided once here so every node applies the same map.
        # If the old backup becomes the owner, the old owner (which has the data) becomes backup.
        new_backup = blk["backup"] if blk["backup"] != to_node else from_node
        change = {
            "type": "MERGE",
            "eventId": event_id,
            "seats": list(seats),
            "from": from_node,
            "to": to_node,
            "newBackup": new_backup,
        }
        if not _validate_change_locked(change):
            return False
        _in_flight_keys.add(key)

    def worker() -> None:
        try:
            _run_2pc(change)
        finally:
            with _lock:
                _in_flight_keys.discard(key)

    threading.Thread(target=worker, daemon=True).start()
    return True


# ---------------------------------------------------------------------------
# Participant 2PC handlers (local + HTTP)
# ---------------------------------------------------------------------------

def _local_prepare(tx_id: str, new_version: int, change: dict) -> dict:
    logger.log("MAP_PREPARE", txId=tx_id, newVersion=new_version, changeType=change.get("type"))
    with _lock:
        if _pending_tx:
            return {"vote": "NO"}
        if new_version != _map["version"] + 1:
            return {"vote": "NO"}
        if not _validate_change_locked(change):
            return {"vote": "NO"}

        _pending_tx[tx_id] = {
            "newVersion": new_version,
            "change": copy.deepcopy(change),
            "preparedAt": time.monotonic(),
            "frozenLocally": False,
        }

    # During SPLIT or MERGE, the old owner freezes & transfers the block during PREPARE
    ctype = change.get("type")
    if ctype in ("SPLIT", "MERGE") and change.get("from") == config.MY_ID:
        ev_id = change["eventId"]
        seats = change["seats"]
        to_node = change["to"]
        try:
            exported = store.export_block(ev_id, seats)
            with _lock:
                if tx_id in _pending_tx:
                    _pending_tx[tx_id]["frozenLocally"] = True

            res = net.send(to_node, "/data/transfer", exported, timeout=2.0)
            if not (res and res.get("ack")):
                _cleanup_failed_prepare(tx_id, ev_id, seats)
                return {"vote": "NO"}
        except Exception:
            _cleanup_failed_prepare(tx_id, ev_id, seats)
            return {"vote": "NO"}

    return {"vote": "YES"}


def _cleanup_failed_prepare(tx_id: str, ev_id: str, seats: list[int]) -> None:
    should_unfreeze = False
    with _lock:
        entry = _pending_tx.pop(tx_id, None)
        if entry and entry.get("frozenLocally"):
            should_unfreeze = True
    if should_unfreeze:
        try:
            store.unfreeze_block(ev_id, seats)
        except Exception:
            pass


def _local_commit(tx_id: str) -> None:
    with _lock:
        entry = _pending_tx.pop(tx_id, None)
        if not entry:
            return
        change = entry["change"]
        new_version = entry["newVersion"]
        _apply_change_locked(change, new_version)

    ctype = change.get("type")
    ev_id = change.get("eventId")
    logger.log("MAP_COMMIT", txId=tx_id, change=ctype, eventId=ev_id, version=new_version)

    me = config.MY_ID
    seats = change.get("seats")

    def new_backup_of_block():
        """Backup of the changed block, read from the map we just updated."""
        where = lookup(ev_id, seats[0]) if seats else None
        return where["backup"] if where else None

    def copy_in_background(target):
        """Give a new backup its copy without delaying the commit reply."""
        threading.Thread(target=transfer.copy_block,
                         args=(target, ev_id, seats), daemon=True).start()

    if ctype in ("SPLIT", "MERGE"):
        logger.log(ctype, eventId=ev_id, seats=seats, fromNode=change["from"], toNode=change["to"])
        backup = new_backup_of_block()
        try:
            if change.get("from") == me:
                if backup == me:
                    # Old owner becomes the backup of the moved block: keep its copy
                    store.unfreeze_block(ev_id, seats)
                else:
                    # Data now lives on the new owner (and its backup)
                    store.drop_block(ev_id, seats)
            if change.get("to") == me and backup not in (None, me, change.get("from")):
                # The new backup never had this block: send it a copy
                copy_in_background(backup)
        except Exception:
            pass

    elif ctype == "FAILOVER":
        logger.log(
            "FAILOVER",
            eventId=ev_id,
            seats=seats,
            deadNode=change["deadNode"],
            newOwner=change["newOwner"],
            newBackup=change.get("newBackup"),
        )
        if change.get("newOwner") == me and change.get("deadNode") != me:
            try:
                store.promote_backup(ev_id, seats)
                if change.get("newBackup") not in (None, me):
                    # The fresh backup has no data yet: send it a copy
                    copy_in_background(change["newBackup"])
            except Exception:
                pass


def _local_abort(tx_id: str) -> None:
    unfreeze_args = None
    with _lock:
        entry = _pending_tx.pop(tx_id, None)
        if entry:
            change = entry["change"]
            if entry.get("frozenLocally"):
                unfreeze_args = (change["eventId"], change["seats"])

    logger.log("MAP_ABORT", txId=tx_id)
    if unfreeze_args is not None:
        try:
            store.unfreeze_block(*unfreeze_args)
        except Exception:
            pass


# ---------------------------------------------------------------------------
# Failover & background safety hooks
# ---------------------------------------------------------------------------

def _handle_node_dead(dead_node: int) -> None:
    """Triggered by election.py when a peer is declared dead."""
    if election.coordinator_id() != config.MY_ID:
        return

    with _lock:
        affected = []
        for ev_id, blocks in _map["events"].items():
            for blk in blocks:
                if blk["owner"] == dead_node or blk["backup"] == dead_node:
                    affected.append((ev_id, copy.deepcopy(blk)))

    for ev_id, blk in affected:
        if blk["owner"] == dead_node:
            new_owner = blk["backup"]
            if new_owner is None or new_owner == dead_node:
                alive = [nid for nid in _alive_sorted() if nid != dead_node]
                if not alive:
                    continue
                new_owner = alive[0]
            new_backup = _pick_backup(new_owner, exclude={dead_node})
        else:
            # Only the backup died; keep current owner and assign a fresh backup
            new_owner = blk["owner"]
            new_backup = _pick_backup(new_owner, exclude={dead_node})

        change = {
            "type": "FAILOVER",
            "eventId": ev_id,
            "seats": blk["seats"],
            "deadNode": dead_node,
            "newOwner": new_owner,
            "newBackup": new_backup,
        }
        _run_2pc(change)


def _handle_stale_version(coord_id: int, remote_version: int) -> None:
    """Pulls the latest ownership map if a heartbeat reveals we missed a commit."""
    res = net.send(coord_id, "/map", timeout=1.0, method="GET")
    if not isinstance(res, dict) or "version" not in res or "events" not in res:
        return
    with _lock:
        if res["version"] > _map["version"] and not _pending_tx:
            _map["version"] = int(res["version"])
            _map["events"] = copy.deepcopy(res["events"])


def _pending_watchdog() -> None:
    """Aborts stale prepared transactions if the coordinator crashed mid-2PC."""
    while True:
        time.sleep(0.5)
        now = time.monotonic()
        expired_tx_ids = []
        with _lock:
            for tx_id, entry in _pending_tx.items():
                if now - entry["preparedAt"] > PENDING_EXPIRY:
                    expired_tx_ids.append(tx_id)
        for tx_id in expired_tx_ids:
            _local_abort(tx_id)


def _ensure_hooks() -> None:
    global _hooks_initialized
    with _lock:
        if _hooks_initialized:
            return
        _hooks_initialized = True

    election.set_callbacks(
        on_node_dead=_handle_node_dead,
        get_map_version=version,
        on_stale_version=_handle_stale_version,
    )
    threading.Thread(target=_pending_watchdog, daemon=True).start()


# ---------------------------------------------------------------------------
# Flask HTTP routes (INTERFACES.md)
# ---------------------------------------------------------------------------

def register_routes(app) -> None:
    _ensure_hooks()

    @app.get("/map")
    def get_map_route():
        return jsonify(get_map())

    @app.post("/map/create_request")
    def create_request_route():
        d = request.get_json(silent=True) or {}
        if election.coordinator_id() != config.MY_ID:
            return jsonify(accepted=False), 409
        ok = _coordinate_create(
            d["eventId"],
            int(d["totalSeats"]),
            preferred_owner=d.get("preferredOwner"),
        )
        return jsonify(accepted=ok)

    @app.post("/map/split_request")
    def split_request():
        d = request.get_json(silent=True) or {}
        if election.coordinator_id() != config.MY_ID:
            return jsonify(accepted=False), 409
        ok = _enqueue_split(d["eventId"], d["seats"], int(d["from"]))
        return jsonify(accepted=ok)

    @app.post("/map/merge_request")
    def merge_request():
        d = request.get_json(silent=True) or {}
        if election.coordinator_id() != config.MY_ID:
            return jsonify(accepted=False), 409
        ok = _enqueue_merge(d["eventId"], d["seats"], int(d["from"]), int(d["to"]))
        return jsonify(accepted=ok)

    @app.post("/map/prepare")
    def prepare():
        d = request.get_json(silent=True) or {}
        res = _local_prepare(d["txId"], int(d["newVersion"]), d["change"])
        return jsonify(res)

    @app.post("/map/commit")
    def commit():
        d = request.get_json(silent=True) or {}
        _local_commit(d["txId"])
        return jsonify(ok=True)

    @app.post("/map/abort")
    def abort():
        d = request.get_json(silent=True) or {}
        _local_abort(d["txId"])
        return jsonify(ok=True)