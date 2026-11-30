# coordination/election.py
import threading
import time
from typing import Callable, Optional
from flask import jsonify, request

import config
import logger
import net

HEARTBEAT_INTERVAL = 1.0      # Coordinator sends heartbeats every 1 s
DEAD_TIMEOUT = 3.0            # Node declared dead after 3 s of silence
ELECTION_RPC_TIMEOUT = 0.8    # Timeout for /election/election replies
COORDINATOR_WAIT = 1.5        # Wait for higher node to broadcast COORDINATOR

_lock = threading.RLock()
_coordinator_id: Optional[int] = None
_alive: set[int] = set()
_last_seen: dict[int, float] = {}
_election_in_progress: bool = False
_started: bool = False

# Optional hooks registered by ownership.py (keeps module coupling clean)
_on_node_dead: Optional[Callable[[int], None]] = None
_get_map_version: Callable[[], int] = lambda: 0
_on_stale_version: Optional[Callable[[int, int], None]] = None


def set_callbacks(
    on_node_dead: Optional[Callable[[int], None]] = None,
    get_map_version: Optional[Callable[[], int]] = None,
    on_stale_version: Optional[Callable[[int, int], None]] = None,
) -> None:
    """Allows ownership.py to hook into node death and map version drift."""
    global _on_node_dead, _get_map_version, _on_stale_version
    with _lock:
        if on_node_dead is not None:
            _on_node_dead = on_node_dead
        if get_map_version is not None:
            _get_map_version = get_map_version
        if on_stale_version is not None:
            _on_stale_version = on_stale_version


def coordinator_id() -> Optional[int]:
    with _lock:
        return _coordinator_id


def alive_nodes() -> set[int]:
    with _lock:
        return set(_alive)


def mark_peer_alive(peer_id: int) -> None:
    """Records fresh contact from peer_id."""
    if peer_id is None or peer_id not in config.NODES:
        return
    with _lock:
        _last_seen[peer_id] = time.monotonic()
        _alive.add(peer_id)


def mark_peer_dead(peer_id: int, reason: str = "timeout") -> None:
    """Marks peer_id dead once and triggers the failover callback if registered."""
    if peer_id is None or peer_id == config.MY_ID:
        return
    cb = None
    with _lock:
        if peer_id not in _alive:
            return
        _alive.discard(peer_id)
        if _coordinator_id == peer_id:
            globals()["_coordinator_id"] = None
        cb = _on_node_dead

    logger.log("NODE_DEAD", nodeId=peer_id, detectedBy=config.MY_ID, reason=reason)
    if cb is not None:
        # Run failover outside the lock and off the heartbeat thread
        threading.Thread(target=cb, args=(peer_id,), daemon=True).start()


def _peer_ids() -> list[int]:
    return [nid for nid in config.NODES if nid != config.MY_ID]


def _become_coordinator() -> None:
    with _lock:
        global _coordinator_id, _election_in_progress
        _coordinator_id = config.MY_ID
        _election_in_progress = False
        _alive.add(config.MY_ID)
        _last_seen[config.MY_ID] = time.monotonic()

    logger.log("COORDINATOR_ELECTED", coordinatorId=config.MY_ID)
    # Broadcast outside the lock so slow peers never block local state
    replies = net.broadcast(
        "/election/coordinator",
        {"coordinatorId": config.MY_ID},
        timeout=ELECTION_RPC_TIMEOUT,
    )
    for pid, res in replies.items():
        if res is not None:
            mark_peer_alive(pid)


def trigger_election() -> None:
    """Starts a Bully election in a background thread if one is not already running."""
    with _lock:
        global _election_in_progress
        if _election_in_progress:
            return
        _election_in_progress = True

    threading.Thread(target=_run_election, daemon=True).start()


def _run_election() -> None:
    logger.log("ELECTION_START", nodeId=config.MY_ID)
    higher_peers = [pid for pid in config.NODES if pid > config.MY_ID]

    if not higher_peers:
        _become_coordinator()
        return

    # Query all higher peers in parallel so one dead peer doesn't delay the rest
    got_answer = False
    answer_lock = threading.Lock()

    def ask_peer(pid: int) -> None:
        nonlocal got_answer
        res = net.send(
            pid,
            "/election/election",
            {"from": config.MY_ID},
            timeout=ELECTION_RPC_TIMEOUT,
        )
        if res is not None:
            mark_peer_alive(pid)
            if res.get("answer"):
                with answer_lock:
                    got_answer = True

    threads = [threading.Thread(target=ask_peer, args=(pid,), daemon=True) for pid in higher_peers]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=ELECTION_RPC_TIMEOUT + 0.1)

    if not got_answer:
        _become_coordinator()
        return

    # A higher node answered: wait briefly for it to broadcast COORDINATOR
    deadline = time.monotonic() + COORDINATOR_WAIT
    while time.monotonic() < deadline:
        with _lock:
            if _coordinator_id is not None and _coordinator_id > config.MY_ID:
                globals()["_election_in_progress"] = False
                return
        time.sleep(0.1)

    # Higher node answered but crashed before broadcasting COORDINATOR -> retry
    with _lock:
        global _election_in_progress
        _election_in_progress = False
    trigger_election()


def _monitor_loop() -> None:
    """Background loop: sends heartbeats as coordinator, checks timeouts as follower."""
    last_hb_sent = 0.0
    while True:
        time.sleep(0.25)
        now = time.monotonic()
        coord = coordinator_id()

        if coord == config.MY_ID:
            if now - last_hb_sent >= HEARTBEAT_INTERVAL:
                last_hb_sent = now
                try:
                    ver = _get_map_version()
                except Exception:
                    ver = 0

                payload = {"coordinatorId": config.MY_ID, "mapVersion": ver}
                for pid in _peer_ids():
                    res = net.send(pid, "/election/heartbeat", payload, timeout=0.6)
                    if res is not None:
                        mark_peer_alive(pid)

                # Check if any peer has been silent beyond DEAD_TIMEOUT
                check_time = time.monotonic()
                with _lock:
                    stale_peers = [
                        pid
                        for pid in _peer_ids()
                        if pid in _alive and (check_time - _last_seen.get(pid, 0.0) > DEAD_TIMEOUT)
                    ]
                for pid in stale_peers:
                    mark_peer_dead(pid, reason="heartbeat_timeout")

        elif coord is None:
            trigger_election()

        else:
            # Follower: monitor coordinator liveness
            with _lock:
                coord_last_seen = _last_seen.get(coord, 0.0)
            if now - coord_last_seen > DEAD_TIMEOUT:
                mark_peer_dead(coord, reason="coordinator_timeout")
                trigger_election()


def start() -> None:
    """Starts heartbeat / failure-detection threads and triggers initial election."""
    global _started
    with _lock:
        if _started:
            return
        _started = True
        now = time.monotonic()
        _alive.clear()
        _last_seen.clear()
        for nid in config.NODES:
            _alive.add(nid)
            _last_seen[nid] = now

    threading.Thread(target=_monitor_loop, daemon=True).start()
    trigger_election()


def register_routes(app) -> None:
    @app.route("/election/election", methods=["POST"])
    def handle_election():
        data = request.get_json(silent=True) or {}
        sender = data.get("from")
        if isinstance(sender, int):
            mark_peer_alive(sender)

        # If a lower node started an election, answer and take over
        if isinstance(sender, int) and sender < config.MY_ID:
            trigger_election()
        return jsonify({"answer": True})

    @app.route("/election/coordinator", methods=["POST"])
    def handle_coordinator():
        data = request.get_json(silent=True) or {}
        new_coord = data.get("coordinatorId")
        if not isinstance(new_coord, int) or new_coord not in config.NODES:
            return jsonify({"ok": False, "error": "invalid coordinatorId"}), 400

        # If a lower node claims coordinator while we are alive, bully it
        if new_coord < config.MY_ID:
            mark_peer_alive(new_coord)
            trigger_election()
            return jsonify({"ok": True})

        with _lock:
            global _coordinator_id, _election_in_progress
            changed = _coordinator_id != new_coord
            _coordinator_id = new_coord
            _election_in_progress = False
            _alive.add(new_coord)
            _last_seen[new_coord] = time.monotonic()

        if changed:
            logger.log("COORDINATOR_ELECTED", coordinatorId=new_coord)
        return jsonify({"ok": True})

    @app.route("/election/heartbeat", methods=["POST"])
    def handle_heartbeat():
        data = request.get_json(silent=True) or {}
        coord = data.get("coordinatorId")
        remote_version = data.get("mapVersion")

        if not isinstance(coord, int) or coord not in config.NODES:
            return jsonify({"ok": False, "error": "invalid coordinatorId"}), 400

        # Split-brain healing: if we have a higher ID than the sender, start election
        if coord < config.MY_ID:
            mark_peer_alive(coord)
            trigger_election()
            return jsonify({"ok": True})

        stale_cb = None
        local_version = 0
        with _lock:
            global _coordinator_id, _election_in_progress
            _coordinator_id = coord
            _election_in_progress = False
            _alive.add(coord)
            _last_seen[coord] = time.monotonic()

            if isinstance(remote_version, int):
                try:
                    local_version = _get_map_version()
                except Exception:
                    local_version = 0
                if remote_version > local_version and _on_stale_version is not None:
                    stale_cb = _on_stale_version

        if stale_cb is not None:
            threading.Thread(
                target=stale_cb, args=(coord, remote_version), daemon=True
            ).start()

        return jsonify({"ok": True})