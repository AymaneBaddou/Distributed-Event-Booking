# coordination/balancer.py
"""Load-based split / merge decisions (owner: Aymane)."""
import threading
import time

import config
from coordination import election, ownership

CHECK_INTERVAL = 2.0      # Poll load_stats() every 2 s
COOLDOWN_SEC = 6.0        # Wait for 5 s load window to settle after a split/merge
MIN_SPLIT_SEATS = 2       # Minimum seats in a block required before splitting
MIN_BLOCK_LIFETIME = 15.0 # A block must exist this long on its owner before it may merge back
LOW_LOAD_PERIOD = 10.0    # Load must stay below the merge threshold this long before merging

_lock = threading.Lock()
_started = False
_last_action_ts: dict[str, float] = {}
# Hysteresis state (prevents split/merge flapping):
_owned_since: dict[tuple, float] = {}   # (event_id, first, last) -> when this node first owned it
_low_since: dict[str, float] = {}       # event_id -> when its load first dropped below merge threshold


def _split_threshold() -> float:
    return float(getattr(config, "SPLIT_THRESHOLD", 20.0))


def _merge_threshold() -> float:
    return float(getattr(config, "MERGE_THRESHOLD", 5.0))


def _in_cooldown(event_id: str, now: float) -> bool:
    last = _last_action_ts.get(event_id, 0.0)
    return (now - last) < COOLDOWN_SEC


def _track_ownership(events: dict, now: float) -> None:
    """Remember when this node started owning each block (new owners after a
    split have no load history yet, so they must not merge immediately)."""
    current = set()
    for event_id, blocks in events.items():
        for b in blocks:
            if b.get("owner") == config.MY_ID:
                key = (event_id, b["seats"][0], b["seats"][1])
                current.add(key)
                _owned_since.setdefault(key, now)
    for key in list(_owned_since):
        if key not in current:
            del _owned_since[key]


def _evaluate_once() -> None:
    # Lazy import prevents circular dependency with data/ during node startup
    from data import store

    try:
        stats = store.load_stats() or {}
    except Exception:
        return

    current_map = ownership.get_map()
    events = current_map.get("events", {})
    alive = election.alive_nodes()
    if len(alive) < 2:
        return

    now = time.monotonic()
    split_thresh = _split_threshold()
    merge_thresh = _merge_threshold()
    _track_ownership(events, now)

    for event_id, blocks in events.items():
        rps = float(stats.get(event_id, 0.0))

        # Low-load streak: starts when load first drops below the merge threshold
        if rps < merge_thresh:
            _low_since.setdefault(event_id, now)
        else:
            _low_since.pop(event_id, None)

        if not blocks or _in_cooldown(event_id, now):
            continue

        my_blocks = [b for b in blocks if b.get("owner") == config.MY_ID]
        if not my_blocks:
            continue

        # 1. High load -> split our largest block to another alive node
        if rps > split_thresh:
            largest = max(my_blocks, key=lambda b: b["seats"][1] - b["seats"][0] + 1)
            first, last = largest["seats"]
            if (last - first + 1) >= MIN_SPLIT_SEATS:
                mid = (first + last) // 2
                split_range = [mid + 1, last]
                if ownership.request_split(event_id, split_range, from_node=config.MY_ID):
                    _last_action_ts[event_id] = now
            continue

        # 2. Low load for long enough & event is split -> merge secondary block back
        low_for = now - _low_since.get(event_id, now)
        if rps < merge_thresh and len(blocks) > 1 and low_for >= LOW_LOAD_PERIOD:
            ordered = sorted(blocks, key=lambda b: b["seats"][0])
            primary_block = ordered[0]
            target_owner = primary_block["owner"]

            # Only non-primary block owners initiate merge into the primary owner
            if target_owner != config.MY_ID and target_owner in alive:
                secondary = max(my_blocks, key=lambda b: b["seats"][0])
                key = (event_id, secondary["seats"][0], secondary["seats"][1])
                owned_for = now - _owned_since.get(key, now)
                if secondary["seats"][0] > primary_block["seats"][0] and owned_for >= MIN_BLOCK_LIFETIME:
                    if ownership.request_merge(
                        event_id,
                        list(secondary["seats"]),
                        from_node=config.MY_ID,
                        to_node=target_owner,
                    ):
                        _last_action_ts[event_id] = now


def _balancer_loop() -> None:
    while True:
        time.sleep(CHECK_INTERVAL)
        try:
            _evaluate_once()
        except Exception:
            # Keep background balancer alive even if a transient RPC fails
            pass


def start() -> None:
    """Starts the background thread that triggers split/merge based on load."""
    global _started
    with _lock:
        if _started:
            return
        _started = True

    threading.Thread(target=_balancer_loop, daemon=True).start()


def register_routes(app) -> None:
    """Balancer exposes no extra HTTP endpoints; kept for module contract uniformity."""
    pass
