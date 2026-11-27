# DEBS – Interface Contract (frozen 27.11.2026)

**Rule:** nobody changes a function signature or a message format below without telling the group chat first.
Each person only edits their own files:

| Owner | Files |
|---|---|
| Aymane (A) | `coordination/` |
| Mariam (B) | `data/` |
| Salma (C) | `node.py`, `config.py`, `net.py`, `logger.py`, `client/`, `scripts/` |

Every module ships as a **stub** that already runs, so everyone can work against fakes of the others.
Replace the stub body with the real implementation; keep the signature.

---

## 1. Python functions each person provides

### Salma – infrastructure
```python
config.NODES                 # {1: (host, port), 2: ..., 3: ...}
config.MY_ID                 # int, set at startup
config.set_my_id(node_id)

net.send(node_id, path, payload=None, timeout=1.0, method="POST") -> dict | None
    # None = node unreachable / timeout / blocked by simulated partition
net.broadcast(path, payload=None, timeout=1.0) -> {node_id: dict | None}   # all peers except me
net.set_partition(peer_id, blocked: bool, delay_ms: int = 0)

logger.log(event_type: str, **fields)   # e.g. log("BOOK_OK", event="E1", seat=7)
```

### Aymane – coordination
```python
election.start()                    # starts heartbeat / failure-detection threads
election.coordinator_id() -> int | None
election.alive_nodes() -> set[int]

ownership.version -> int
ownership.lookup(event_id, seat_id) -> {"owner": int, "backup": int} | None
ownership.get_map() -> dict         # {"version": int, "events": {event_id: [block, ...]}}
ownership.register_event(event_id, total_seats)   # called by data layer on create

balancer.start()                    # thread: reads store.load_stats(), triggers split/merge
```
A **block** is: `{"seats": [first, last], "owner": node_id, "backup": node_id}`

### Mariam – data
```python
store.create_event(event_id, name, total_seats) -> dict
store.book(request_id, event_id, seat_id, user_id) -> (http_status, dict)   # 200 / 409
store.cancel(request_id, booking_id) -> (http_status, dict)
store.get_events() -> dict

store.export_block(event_id, seat_range) -> dict   # FREEZES the block, returns its data
store.import_block(data: dict)                       # receiver loads it
store.drop_block(event_id, seat_range)               # old owner deletes after COMMIT
store.unfreeze_block(event_id, seat_range)           # on ABORT
store.promote_backup(event_id, seat_range)           # backup copy becomes owned copy
store.load_stats() -> {event_id: requests_per_second}
```

Every module also exposes `register_routes(app)` so `node.py` can mount its HTTP endpoints.

---

## 2. HTTP messages (JSON over HTTP)

### Client ↔ any node (Mariam)
| Endpoint | Request | Response |
|---|---|---|
| `POST /events/create` | `{requestId, eventId, name, totalSeats}` | `200 {eventId}` |
| `POST /book` | `{requestId, eventId, seatId, userId}` | `200 {bookingId}` · `409 {error:"SEAT_TAKEN"}` · `307 {owner, mapVersion}` · `503 {error:"BLOCK_FROZEN"}` |
| `POST /cancel` | `{requestId, bookingId}` | `200` · `404` · `307 {owner, mapVersion}` |
| `GET /events` | – | `{events: {...}}` |

### Owner ↔ backup (Mariam)
| Endpoint | Request | Response |
|---|---|---|
| `POST /data/replicate` | `{op:"BOOK"\|"CANCEL"\|"CREATE", ...same fields}` | `{ack: true}` |
| `POST /data/transfer` | `{eventId, seats:[a,b], seatState:{...}, bookings:{...}}` | `{ack: true}` |

### Election (Aymane) – Bully, highest id wins
| Endpoint | Request | Response |
|---|---|---|
| `POST /election/election` | `{from}` | `{answer: true}` |
| `POST /election/coordinator` | `{coordinatorId}` | `{ok: true}` |
| `POST /election/heartbeat` | `{coordinatorId, mapVersion}` | `{ok: true}` |

### Ownership map, two-phase commit (Aymane)
| Endpoint | Request | Response |
|---|---|---|
| `POST /map/split_request` | `{eventId, seats:[a,b], from}` (owner → coordinator) | `{accepted}` |
| `POST /map/prepare` | `{txId, newVersion, change}` | `{vote: "YES"\|"NO"}` |
| `POST /map/commit` | `{txId}` | `{ok: true}` |
| `POST /map/abort` | `{txId}` | `{ok: true}` |
| `GET /map` | – | full map |

`change` is one of:
`{type:"SPLIT", eventId, seats, from, to}` · `{type:"MERGE", eventId, seats, from, to}` · `{type:"FAILOVER", eventId, seats, deadNode, newOwner, newBackup}` · `{type:"CREATE", eventId, blocks:[...]}`

### Status & admin (Salma)
| Endpoint | Request | Response |
|---|---|---|
| `GET /status` | – | `{nodeId, coordinator, alive, mapVersion, load}` |
| `POST /admin/crash` | – | node stops answering (process exits) |
| `POST /admin/partition` | `{peerId, blocked, delayMs}` | `{ok: true}` |

---

## 3. Split sequence (A + B handoff)
1. Owner's balancer sees load > threshold → `POST /map/split_request` to coordinator.
2. Coordinator picks least-loaded alive node `to`, sends `/map/prepare` to all alive nodes.
3. On prepare, **old owner** calls `store.export_block()` (freeze) and sends `/data/transfer` to `to`; votes YES only if transfer ack'd.
4. All YES → `/map/commit` → everyone applies change, `version += 1`; old owner calls `store.drop_block()`.
   Any NO / timeout → `/map/abort` → old owner calls `store.unfreeze_block()`.

## 4. Log event names (use these in `log()`)
`NODE_START, ELECTION_START, COORDINATOR_ELECTED, NODE_DEAD, MAP_PREPARE, MAP_COMMIT, MAP_ABORT,
SPLIT, MERGE, FAILOVER, BOOK_OK, BOOK_CONFLICT, CANCEL_OK, REDIRECT, REPLICATE, TRANSFER, PARTITION`
